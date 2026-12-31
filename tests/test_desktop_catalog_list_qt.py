# -*- coding: utf-8 -*-
# ruff: noqa: F811 -- a test's argument has the name of the fixture imported for it
"""The desktop's Browse by Identification: its list in three views and what is ticked in it
(desktop/catalog_list.py, catalog_chosen.py), the list gone through in the Manuscript Viewer
(catalog_window.py) and the page it begins with (catalog_start.py). The real tab, as in
tests/test_desktop_catalog_browse_qt.py; no picture is fetched."""
import copy
import io
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QEvent, QPoint, QSize, Qt  # noqa: E402
from PyQt6.QtGui import QContextMenuEvent, QFont, QHelpEvent, QImage, QTextDocumentFragment  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QListView, QMessageBox, QPushButton  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_desktop_catalog_browse_qt import (  # noqa: E402, F401 -- its fixtures
    _answer, _chips, _drawn, _rows, _turns, asked, svc, tab,
)
from test_edit_mode_page_change_qt import (  # noqa: E402, F401 -- the real Browse
    _personal_state_in_tmp, answers, browse,
)

import genizah_core  # noqa: E402
from desktop import (  # noqa: E402
    catalog_browse, catalog_chosen, catalog_excel, catalog_list, catalog_start, catalog_window, search_idle,
)
from desktop import result_dialog as rd  # noqa: E402
from desktop.widgets import shelfmark_tree_picker as shelf  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from shared import catalog_start as choices  # noqa: E402
from shared.best_text import BestTexts, TextCredit  # noqa: E402

LEFT, NONE = Qt.MouseButton.LeftButton, Qt.KeyboardModifier.NoModifier
ON, OFF, SOME = Qt.CheckState.Checked, Qt.CheckState.Unchecked, Qt.CheckState.PartiallyChecked


def _sid(n):
    return f"99{n:07d}0205171"


def _listed(tab, asked, n=5, total=None, start=1):
    """The whole list, its first page answered."""
    tab._catalog_list_again(whole=True)
    _answer(asked, _rows(n, start), total or n)
    return tab._catalog_list


def _until(test, limit=5.0):
    end = time.monotonic() + limit
    while not test() and time.monotonic() < end:
        QApplication.processEvents()
        time.sleep(0.005)
    assert test()


def _center(view, n, part):
    index = view.model().index(n, 0)
    view.scrollTo(index)
    zones = view.itemDelegate().zones(view.visualRect(index), index.data(catalog_list.ROW), view.isRightToLeft())
    return zones[part].center()


def _press(view, n, part):
    QTest.mouseClick(view.viewport(), LEFT, NONE, _center(view, n, part))
    _turns()


# -- what a manuscript is said to be ------------------------------------------------------------

def _row(**more):
    row = catalog_list.read_row({"sys_id": "1"}, None, "en")
    return {**row, **more}


def test_a_manuscript_is_said_once_by_what_is_known_of_it():
    said = catalog_list.what_it_is
    assert said(_row(identification="Rashi - Berakhot", about="Commentary")) == "Rashi - Berakhot \u00b7 Commentary"
    assert said(_row(identification="Berakhot", about="Talmud, Berakhot")) == "Talmud, Berakhot"
    assert said(_row()) == "" and said(_row(catalogued=False)) == genizah_core.tr("No catalogue record")
    assert said(_row(catalogued=False, about="Letter")) == "Letter"


def test_the_facts_keep_their_order_whatever_their_direction():
    row = _row(library="CUL", domain="\u05de\u05db\u05ea\u05d1\u05d9\u05dd", date="1101\u20131299", pgp=True)
    assert catalog_list.facts(row) == " \u00b7 ".join(
        f"\u2068{one}\u2069" for one in ("CUL", row["domain"], row["date"], "PGP"))


def test_the_details_are_written_into_the_rows_and_one_not_found_stays_unread():
    rows = [_row(sys_id="1"), _row(sys_id="2")]
    catalog_list.describe(rows, {"1": {"title": "", "description": "A letter", "snippet": "shalom", "pgp": True}}, "en")
    assert rows[0]["about"] == "A letter" and rows[0]["text"] == "shalom" and rows[0]["pgp"] and rows[0]["read"]
    assert not rows[0]["printed"] and not rows[1]["read"]


def test_the_text_has_whose_it_is_at_its_end_and_in_full_when_pointed_at(tab, asked):
    one, pgp = _listed(tab, asked, 3), TextCredit("pgp", "S. D. Goitein")
    lines, texts = one.lines, []
    one.rows.rows[0].update(text="\u05e9\u05dc\u05d5\u05dd " * 60, credit=pgp, read=True)
    one.rows.rows[1].update(text="\u05e9\u05dc\u05d5\u05dd " * 60, credit=None, read=True)
    drawn = catalog_list.written
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(catalog_list, "written", lambda painter, room, text, *a, **k: (
            texts.append((text, room.left(), room.right())), drawn(painter, room, text, *a, **k))[1])
        lines.viewport().grab()
    name, = [t for t in texts if t[0] == "PGP"]
    credited, plain = [t for t in texts if t[0].startswith("\u05e9\u05dc\u05d5\u05dd")][:2]
    assert name[1] == plain[1] and credited[1] > name[2] and credited[2] == plain[2]      # beside it, never over it
    assert lines.tip(one.rows.index(0), "text") == "<div>PGP edition (\u2068S. D. Goitein\u2069)</div>"
    assert "PGP edition" not in lines.tip(one.rows.index(0), "row") and "edition" not in lines.tip(one.rows.index(1), "text")


def test_the_list_reads_the_best_text_with_the_windows_engine(tab, monkeypatch):
    given = []
    monkeypatch.setattr(catalog_list, "row_details", lambda ids, *_a, best=None, **_k: given.append(best) or {})
    catalog_list.reader(tab, "en", 100)([_sid(1)])
    assert isinstance(given[0], BestTexts) and given[0]._engine() is getattr(tab, "searcher", None)


# -- the views ----------------------------------------------------------------------------------

def test_the_view_and_the_images_size_are_kept_between_runs(tab, asked):
    one = _listed(tab, asked)
    assert one.view == "list" and one.stack.currentWidget() is one.lines
    buttons = {b.text().strip(): b for b in tab.panel.findChildren(QPushButton) if b.isCheckable() and b.isVisible()}
    assert buttons["Image and text"].isChecked()
    buttons["Images"].click()
    assert one.stack.currentWidget() is one.cards and buttons["Images"].isChecked()
    one.step_size(1)
    again = catalog_list.ManuscriptList(tab, tab.catalog_results_table, tab._CAT_COL_SHELF)
    assert (again.view, again.size_key) == ("gallery", "l")
    for _ in range(5):
        one.step_size(-1)
    assert one.size_key == "s"                                       # the smallest


def test_larger_images_are_fewer_in_a_row_and_a_row_fills_the_room(tab, asked):
    one = _listed(tab, asked, 30)
    one.choose_view("gallery")
    in_a_row = []
    for size in ("s", "m", "l", "xl"):
        one._keep("gallery", size)
        _until(lambda: one.cards.visualRect(one.rows.index(0)).width() == one.cards.itemDelegate()._cell())
        tops = [one.cards.visualRect(one.rows.index(i)).top() for i in range(30)]
        in_a_row.append(tops.count(tops[0]))
        cell = one.cards.visualRect(one.rows.index(0)).width()
        assert 0 <= one.cards.viewport().width() - in_a_row[-1] * cell <= in_a_row[-1] + 1, size
    assert in_a_row == sorted(in_a_row, reverse=True) and len(set(in_a_row)) >= 3


@pytest.mark.parametrize("rtl", (False, True))
@pytest.mark.parametrize("view", ("lines", "cards"))
def test_no_part_of_a_manuscript_covers_another(tab, asked, view, rtl):
    one = _listed(tab, asked)
    if rtl:
        tab.panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    one.choose_view("gallery" if view == "cards" else "list")
    _until(lambda: all(row.get("read") for row in one.rows.rows))       # what is read later would write over these
    one.rows.rows[0]["shelfmark"] = "A very long shelfmark that goes on " * 9
    for row in one.rows.rows[:2]:
        row.update(catalog=3, bib=1250)
    _turns()
    shown = getattr(one, view)
    for n in (0, 1):
        rect = shown.visualRect(one.rows.index(n))
        zones = shown.itemDelegate().zones(rect, one.rows.rows[n], shown.isRightToLeft())
        for name, zone in zones.items():
            if zone.isEmpty():
                continue                                             # no room left for it
            assert rect.contains(zone), name
            for other, there in zones.items():
                if name < other and not there.isEmpty() and {name, other} != {"picture", "tick"}:   # a card's box
                    assert not zone.intersects(there), (name, other)
        near, far = ("view", "bib") if view == "cards" else ("name", "star")
        assert (zones[near].center().x() > zones[far].center().x()) is rtl           # the shelfmark's side first


@pytest.mark.parametrize("rtl", (False, True))
@pytest.mark.parametrize("view", ("list", "gallery"))
def test_what_is_drawn_is_what_is_pressed(tab, asked, monkeypatch, view, rtl):
    done = []
    monkeypatch.setattr(catalog_chosen, "open_page", lambda _one, sid: done.append(("open", sid)))
    monkeypatch.setattr(catalog_chosen, "browse", lambda _one, row: done.append(("browse", row["sys_id"])))
    monkeypatch.setattr(catalog_chosen, "to_list", lambda _one, rows, anchor=None: done.append(("list", rows[0]["sys_id"])))
    monkeypatch.setattr(catalog_chosen, "show_catalog", lambda _one, row: done.append(("catalog", row["sys_id"])))
    monkeypatch.setattr(catalog_chosen, "show_bibliography", lambda _one, row: done.append(("bib", row["sys_id"])))
    one = _listed(tab, asked)
    _until(lambda: all(row.get("read") for row in one.rows.rows))       # what is read later would write over these
    one.rows.rows[1].update(catalog=2, bib=5)
    if rtl:
        tab.panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    one.choose_view(view)
    _turns()
    shown = one.shown()
    for part in ("picture", "name"):                                 # one press points at it, and no more
        _press(shown, 1, part)
    assert not done and shown.currentIndex().row() == 1
    for part in ("view", "browse", "star", "catalog", "bib"):
        _press(shown, 1, part)
    assert done == [(what, _sid(2)) for what in ("open", "browse", "list", "catalog", "bib")] and not len(one.chosen)
    _press(shown, 2, "tick")
    assert list(one.chosen.rows) == [_sid(3)] and len(done) == 5
    _press(shown, 2, "tick")
    assert not len(one.chosen)
    # Pressed on one part and let go on another: neither.
    QTest.mousePress(shown.viewport(), LEFT, NONE, _center(shown, 1, "browse"))
    QTest.mouseRelease(shown.viewport(), LEFT, NONE, _center(shown, 1, "star"))
    assert len(done) == 5


def test_a_double_click_opens_once_and_ticks_twice(tab, asked, monkeypatch):
    opened = []
    monkeypatch.setattr(catalog_chosen, "open_page", lambda _one, sid: opened.append(sid))
    one = _listed(tab, asked)

    def twice(part):
        at = _center(one.lines, 0, part)
        for event in (QTest.mouseClick, QTest.mouseDClick, QTest.mouseRelease):      # as Windows sends it
            event(one.lines.viewport(), LEFT, NONE, at)
    twice("picture")
    assert opened == [_sid(1)]
    twice("text")                                                    # on none of its buttons
    assert opened == [_sid(1)] * 2
    twice("view")                                                    # its first press opened it
    assert opened == [_sid(1)] * 3
    opened.pop()
    twice("tick")
    assert opened == [_sid(1)] * 2 and not len(one.chosen)           # on, and off again


@pytest.mark.parametrize("n, row", ((3, 1), (40, 20)))
def test_a_double_click_in_the_table_opens_the_manuscript(tab, asked, monkeypatch, n, row):
    """So does Enter, as in the two other views; a double click on the box ticks. Seen at the viewer's own
    door: the table asked for ``open_page`` from a module without it."""
    opened = []
    monkeypatch.setattr(catalog_window.Through, "open", lambda _through, sid: opened.append(sid))
    one = _listed(tab, asked, n)
    one.choose_view("table")
    table = one.table

    def twice(column, at=lambda rect: rect.center()):
        for event in (QTest.mouseClick, QTest.mouseDClick, QTest.mouseRelease):       # the bar comes after the first
            event(table.viewport(), LEFT, NONE, at(table.visualItemRect(table.item(row, column))))
    table.scrollToItem(table.item(row, tab._CAT_COL_LIBRARY))
    twice(tab._CAT_COL_LIBRARY)
    assert opened == [_sid(row + 1)] and not len(one.chosen)
    twice(tab._CAT_COL_SHELF)
    assert opened == [_sid(row + 1)] * 2 and not len(one.chosen)
    QTest.keyClick(table, Qt.Key.Key_Return)
    assert opened == [_sid(row + 1)] * 3
    twice(tab._CAT_COL_SHELF, lambda rect: QPoint(rect.left() + 12, rect.center().y()))
    assert opened == [_sid(row + 1)] * 3 and list(one.chosen.rows) == [_sid(row + 1)]


def test_catalogue_and_bibliography_are_there_only_with_something_to_open(tab, asked):
    """In their words with their numbers; short words, then the icons, where there is less room."""
    one = _listed(tab, asked)
    for view in ("list", "gallery"):
        one.choose_view(view)
        shown = one.shown()
        zones = shown.itemDelegate().zones(shown.visualRect(one.rows.index(0)), one.rows.rows[0], False)
        assert not {"catalog", "bib"} & set(zones), view
    row, drawn = {**one.rows.rows[0], "catalog": 2, "bib": 14}, one.lines.itemDelegate()
    whole = [drawn._said(row, name, False)[1] for name in ("catalog", "bib")]
    short = [drawn._said(row, name, True)[1] for name in ("catalog", "bib")]
    assert drawn._said(row, "bib", False)[0] == "Bibliography 14" and drawn._said(row, "bib", True)[0] == "Bib. 14"
    assert list(drawn._counted(row, sum(whole) + 8).values()) == whole
    assert list(drawn._counted(row, sum(whole) + 7).values()) == short
    assert set(drawn._counted(row, 40).values()) == {catalog_list.BUTTON.width()}
    assert drawn._counted({**row, "bib": 0}, 999) == {"catalog": whole[0]}
    assert drawn._counted({**row, "bib": 0}, 40) == {"catalog": catalog_list.BUTTON.width()}     # as its neighbours
    one.rows.rows[0].update(row)
    assert one.lines.tip(one.rows.index(0), "catalog") == "Catalog Records (2)"


def test_the_numbers_come_with_the_details_and_light_the_tables_buttons(tab, asked, svc, monkeypatch):
    monkeypatch.setattr(catalog_list, "row_details", lambda ids, *_a, **_k: {})
    monkeypatch.setattr(svc, "get_catalog_source_counts", lambda ids: {_sid(1): 2})
    monkeypatch.setattr(svc, "get_bibliography_counts", lambda ids: {_sid(2): 7})
    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda **_k: svc)
    one = _listed(tab, asked, 3)
    _until(lambda: one.rows.rows[1]["bib"] == 7)
    assert [(r["catalog"], r["bib"]) for r in one.rows.rows] == [(2, 0), (0, 7), (0, 0)]
    lit = [[one.table_buttons[_sid(n)][name].isEnabled() for name in ("catalog", "bib")] for n in (1, 2, 3)]
    assert lit == [[True, False], [False, True], [False, False]]
    assert one.table_buttons[_sid(2)]["bib"].toolTip() == "Bibliography FJMS (7)"


def test_the_two_windows_open_on_the_manuscript(tab, asked, svc, monkeypatch):
    from desktop import dialogs_scholarly
    made = []

    def window(kind):
        return lambda data, **more: made.append((kind, data, more["sys_id"], more["shelfmark"])) or MagicMock()
    monkeypatch.setattr(dialogs_scholarly, "FjmsCatalogDialog", window("catalog"))
    monkeypatch.setattr(dialogs_scholarly, "FjmsBibliographyDialog", window("bib"))
    monkeypatch.setattr(svc, "get_catalog_detail", lambda sid: {"of": sid})
    monkeypatch.setattr(svc, "get_bibliography", lambda sid: [sid])
    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda **_k: svc)
    tab._emit_feature_opened = lambda **_k: None
    one = _listed(tab, asked)
    row = one.rows.rows[2]
    one.act("catalog", row)
    one.act("bib", row)
    assert made == [("catalog", {"of": _sid(3)}, _sid(3), row["shelfmark"]), ("bib", [_sid(3)], _sid(3), row["shelfmark"])]


# -- a press of the right button ----------------------------------------------------------------

def _right(view, at):
    QApplication.sendEvent(view.viewport(), QContextMenuEvent(
        QContextMenuEvent.Reason.Mouse, at, view.viewport().mapToGlobal(at)))
    _turns()


def test_the_right_button_gives_the_menu_of_the_manuscript_under_it(tab, asked, monkeypatch):
    menus = []
    monkeypatch.setattr(catalog_chosen, "menu_of", lambda _one, row: SimpleNamespace(
        exec=lambda _at: menus.append(row["sys_id"]), deleteLater=lambda: None))
    one = _listed(tab, asked)
    for view in ("list", "gallery"):
        one.choose_view(view)
        _turns()
        shown = one.shown()
        _right(shown, _center(shown, 1, "picture"))
        assert menus.pop() == _sid(2) and shown.currentIndex().row() == 1
    _right(one.cards, one.cards.viewport().rect().bottomRight())     # on none
    assert not menus
    one.choose_view("table")
    tab.catalog_results_table.sortItems(tab._CAT_COL_SHELF, Qt.SortOrder.DescendingOrder)
    item = tab.catalog_results_table.item(0, tab._CAT_COL_SHELF)
    _right(tab.catalog_results_table, tab.catalog_results_table.visualItemRect(item).center())
    assert menus == [_sid(5)]                                        # the row's own, however sorted


def test_the_menu_does_each_thing_with_that_manuscript_alone(tab, ticked, monkeypatch):
    done = []
    for name in ("open_page", "browse", "show_catalog", "to_list", "to_the_desk", "to_puzzle", "find_joins"):
        monkeypatch.setattr(catalog_chosen, name, lambda _one, what, _n=name, **_k: done.append((_n, what)))
    monkeypatch.setattr(catalog_chosen, "_copy", lambda _win, text: done.append(("copy", text)))
    for name in ("submit_correction", "add_comment", "view_corrections", "view_comments"):
        # In the window's own class: one it does not have fails here, as the menu would
        monkeypatch.setattr(GenizahGUI, f"_context_{name}", lambda _win, sid, shelfmark, _n=name: done.append((_n, sid)))
    row = next(row for row in ticked.rows.rows if row["sys_id"] not in ticked.chosen)
    row.update(catalog=2, bib=0)
    tab.browse_reading_desk_active = False
    assert "Add to Reading Desk" not in [action.text() for action in catalog_chosen.menu_of(ticked, row).actions()]
    tab.browse_reading_desk_active = True                            # one is open: it may be added to
    menu = catalog_chosen.menu_of(ticked, row)
    there = {action.text(): action for action in menu.actions() if action.text()}
    assert menu.defaultAction() is there["View result"]
    assert "Catalog Records (2)" in there and not [words for words in there if "Bibliography" in words]
    for words in ("View result", "Browse manuscript", "Catalog Records (2)", "Add to List", "Add to Reading Desk",
                  "Add to Puzzle", "Find joins", "Copy Shelfmark"):
        there[words].trigger()
    sid = row["sys_id"]
    assert done == [("open_page", sid), ("browse", row), ("show_catalog", row), ("to_list", [row]), ("to_the_desk", [row]),
                    ("to_puzzle", [row]), ("find_joins", row), ("copy", row["shelfmark"])]
    done.clear()
    community = [action for action in there["Community"].menu().actions() if action.text()]
    assert [action.text() for action in community] == [
        "Submit Correction...", "Comment or ask...", "View Corrections...", "View Comments..."]
    for action in community:
        action.trigger()
    assert done == [(name, sid) for name in ("submit_correction", "add_comment", "view_corrections", "view_comments")]
    assert not there["Select this one"].isChecked()
    there["Select this one"].trigger()
    assert sid in ticked.chosen and len(ticked.chosen) == 4          # the ones ticked are as they were
    assert catalog_chosen.menu_of(ticked, row).actions()[4].isChecked()


def test_browse_opens_it_and_not_the_shelfmark_typed_before(browse):  # noqa: F811
    """Go to left its shelfmark in the field it types in, and that came before the system number."""
    browse.meta_mgr.resolve_system_by_shelfmark = lambda _typed: {"sys_id": _sid(1), "selected_shelfmark": "T-S 1.1"}
    browse._browse_open_field("shelfmark", "T-S 1.1")
    assert browse.current_browse_sid == _sid(1)
    catalog_chosen.browse(SimpleNamespace(main=browse), {"sys_id": _sid(2), "shelfmark": "T-S 1.2"})
    assert browse.current_browse_sid == _sid(2)


def test_the_keyboard_ticks_and_opens(tab, asked, monkeypatch):
    opened = []
    monkeypatch.setattr(catalog_chosen, "open_page", lambda _one, sid: opened.append(sid))
    one = _listed(tab, asked)
    tab.panel.activateWindow()
    assert catalog_browse.focus_results(tab) is one.lines
    if not one.lines.currentIndex().isValid():                       # an inactive window gets no focus event
        one.lines.setCurrentIndex(one.rows.index(0))
    QTest.keyClick(one.lines, Qt.Key.Key_Down)
    QTest.keyClick(one.lines, Qt.Key.Key_Space)
    QTest.keyClick(one.lines, Qt.Key.Key_Return)
    assert list(one.chosen.rows) == opened == [_sid(2)]


def test_a_button_says_its_name_and_the_words_are_whole_in_the_tooltip(tab, asked):
    one = _listed(tab, asked)
    row = one.rows.rows[0]
    row["about"] = "A <long> letter " * 20
    index = one.rows.index(0)
    assert one.lines.tip(index, "star") == "Add to List" and one.lines.tip(index, "tick") == ""
    assert "A &lt;long&gt; letter" in one.lines.tip(index, "") and one.lines.tip(one.rows.index(1), "") == ""
    at = _center(one.lines, 0, "browse")
    event = QHelpEvent(QEvent.Type.ToolTip, at, one.lines.viewport().mapToGlobal(at))
    assert one.lines.viewportEvent(event)


def test_the_views_text_is_the_tables(tab, asked):
    """A+ and A- set the table's font; its two neighbours are lists of the same manuscripts."""
    one = _listed(tab, asked)
    before = one.lines.visualRect(one.rows.index(0)).height()
    font = QFont(tab.catalog_results_table.font())
    font.setPointSizeF(24)
    tab.catalog_results_table.setFont(font)
    _turns()
    assert one.lines.font().pointSizeF() == one.cards.font().pointSizeF() == 24
    assert one.lines.visualRect(one.rows.index(0)).height() > before


def test_the_results_shortcut_lands_in_the_view_shown(tab, asked, monkeypatch):
    landed = []
    monkeypatch.setattr(tab, "_focus_results_view", lambda view: landed.append(view) or view, raising=False)
    assert catalog_browse.focus_results(tab) is None                 # where to begin is shown
    one = _listed(tab, asked)
    assert catalog_browse.focus_results(tab) is one.lines
    one.choose_view("table")
    assert catalog_browse.focus_results(tab) is one.table and landed == [one.table]
    tab.tabs = SimpleNamespace(currentWidget=lambda: tab.panel)
    tab.catalog_browse_tab = tab.panel
    assert GenizahGUI._focus_section_results(tab) is one.table       # Ctrl+R
    tab._catalog_clear_all_btn.click()                               # where to begin again
    assert catalog_browse.focus_results(tab) is None


# -- what is read of them -----------------------------------------------------------------------

def test_the_details_come_into_the_rows_and_those_of_a_page_left_do_not(tab, asked, monkeypatch):
    read = []

    def details(ids, lang, **_sources):
        read.append(list(ids))
        return {sid: {"title": "", "description": f"about {sid}", "snippet": "words"} for sid in ids}
    monkeypatch.setattr(catalog_list, "row_details", details)
    one = _listed(tab, asked, 3)
    _until(lambda: one.rows.rows[0]["read"])
    assert read == [[_sid(1), _sid(2), _sid(3)]] and one.rows.rows[2]["about"] == f"about {_sid(3)}"
    one.chosen.tick(one.rows.rows[:1], True)
    held = one.rows.rows[0]
    one.show_page(_rows(3))
    assert one.rows.rows[0] == held and one.chosen.rows[_sid(1)] is held     # ticked: already read
    _until(lambda: one.rows.rows[1]["read"])
    assert read[-1] == [_sid(2), _sid(3)]
    one._described(one._gen - 1, {_sid(2): {"description": "late"}})
    assert one.rows.rows[1]["about"] == f"about {_sid(2)}"


def test_nothing_is_read_for_the_list_under_the_page_where_to_begin(tab, asked, monkeypatch):
    read = []
    monkeypatch.setattr(catalog_list, "row_details", lambda ids, *_a, **_k: read.append(ids) or {})
    tab._catalog_start_async_refresh()
    _answer(asked, _rows(3), 3)
    assert not tab._catalog_list._details.busy() and not read
    _listed(tab, asked)
    _until(lambda: read)


def _picture(width=300, height=600, colour=Qt.GlobalColor.red):
    image = QImage(width, height, QImage.Format.Format_RGB32)
    image.fill(colour)
    return image


def test_pictures_are_asked_for_the_manuscripts_in_sight(tab, asked, monkeypatch):
    fetched = []
    monkeypatch.setattr(shelf, "_thumbnail_image", lambda sid, meta, width=0: fetched.append((sid, meta)) or _picture())
    one = _listed(tab, asked, 50, start=300)
    _until(lambda: fetched)
    _until(lambda: shelf.cached_thumbnail(_sid(300)) is not None)
    assert {meta for _sid_, meta in fetched} == {tab.meta_mgr}       # this window's catalogue
    _until(lambda: not one.pictures._pool.running())
    assert len({sid for sid, _meta in fetched}) < 30                 # not the whole page's
    pixmap = one.pictures.pixmap(_sid(300), QSize(76, 78), 2.0)
    assert (pixmap.width(), pixmap.height(), pixmap.devicePixelRatio()) == (152, 156, 2.0)


def test_a_picture_that_does_not_come_is_let_go_after_its_tries(tab, monkeypatch):
    pictures = catalog_list.Pictures(lambda: None)
    clock = [100.0]
    monkeypatch.setattr(catalog_list.time, "monotonic", lambda: clock[0])
    for n in range(shelf.THUMB_TRIES):
        assert not pictures._here("x") and not pictures.has_none("x")
        pictures._answer("x", shelf.NOT_COME)
        assert pictures._here("x")                                   # not at once again
        clock[0] += shelf.THUMB_RETRY_S + 1
    assert pictures._here("x") and pictures.has_none("x")
    pictures._answer("y", None)
    assert pictures.has_none("y") and pictures._here("y")


def test_a_tall_picture_is_cut_from_its_top_and_a_part_about_its_middle():
    image = _picture(100, 300, Qt.GlobalColor.white)
    for y in range(100):
        for x in range(100):
            image.setPixelColor(x, y, Qt.GlobalColor.red)
    top = catalog_list.filling(image, QSize(50, 50), 1.0).toImage()
    assert top.pixelColor(25, 45).red() == 255 and top.pixelColor(25, 45).green() < 60
    middle = catalog_list.filling(image, QSize(50, 50), 1.0, middle=True).toImage()
    assert middle.pixelColor(25, 25).green() == 255


# -- the ticks ----------------------------------------------------------------------------------

def test_the_ticks_are_one_choice_in_every_view_and_on_every_page(tab, asked):
    one, every = _listed(tab, asked, 3), tab._catalog_every_box
    table = tab.catalog_results_table
    assert every.checkState() == OFF and not one.bar.isVisible()
    assert all(table.item(i, tab._CAT_COL_SHELF).data(Qt.ItemDataRole.CheckStateRole) is not None for i in range(3))
    table.item(1, tab._CAT_COL_SHELF).setCheckState(ON)
    assert list(one.chosen.rows) == [_sid(2)] and every.checkState() == SOME
    assert one.bar.isVisible() and one.bar.count.shown_label() == "1 selected"
    every.click()                                                    # all of the list is on this page
    assert list(one.chosen.rows) == [_sid(2), _sid(1), _sid(3)] and every.checkState() == ON
    assert all(table.item(i, tab._CAT_COL_SHELF).checkState() == ON for i in range(3))
    every.click()
    assert not len(one.chosen) and every.checkState() == OFF
    one.chosen.tick([one.rows.rows[0]], True)
    one.bar.buttons["clear"].click()
    assert not len(one.chosen) and not one.bar.isVisible() and every.checkState() == OFF


def test_the_box_over_the_list_ticks_all_of_it_on_every_page(tab, asked):
    one, every = _listed(tab, asked, 3, 7), tab._catalog_every_box
    asked.whole = lambda: {"data": {"results": _rows(7), "total": 7}}
    here = one.rows.rows[1]
    assert every.toolTip() == "Select the whole list"
    pages = len(asked)
    every.click()
    assert asked[-1]["offset"] == 0 and asked[-1]["limit"] >= 7 and len(asked) == pages + 1
    assert {k: v for k, v in asked[-1].items() if k in ("domain", "criteria", "text_all")} == {
        k: v for k, v in asked[pages - 1].items() if k in ("domain", "criteria", "text_all")}
    assert not every.isEnabled() and tab._catalog_wait_label.isVisible()     # it is read
    _until(lambda: len(one.chosen) == 7)
    assert every.isEnabled() and every.checkState() == ON and not tab._catalog_wait_label.isVisible()
    assert one.chosen.rows[_sid(2)] is here                          # what is known of this page's is kept
    tab._catalog_next_btn.click()
    assert not every.isVisible()                                     # nothing to tick while it is read
    _answer(asked, _rows(3, 4), 7)
    assert every.checkState() == ON                                  # the other pages' are ticked too
    one.tick([one.rows.rows[0]], False)
    assert every.checkState() == SOME and len(one.chosen) == 6
    every.click()
    _until(lambda: len(one.chosen) == 7)
    every.click()
    assert not len(one.chosen) and every.checkState() == OFF


def test_a_ticked_manuscript_has_the_lists_works_in_the_list_and_its_own_in_the_selection(tab, asked):
    """A manuscript of several works: each list has the author, the title and the dates its filters found."""
    one = tab._catalog_list
    tab._catalog_list_again(whole=True)
    _answer(asked, [dict(_rows(1)[0], author="Saadya", title="Tafsir", copy_span="1050")], 1)
    _until(lambda: one.rows.rows[0]["read"])
    one.rows.rows[0].update(about="Two works", catalog=3)
    one.chosen.tick([one.rows.rows[0]], True)
    tab._catalog_list_again(whole=True)
    _answer(asked, [dict(_rows(1)[0], author="Maimonides", title="Mishneh Torah", copy_span="1200")], 1)
    here, ticked = one.rows.rows[0], one.chosen.rows[_sid(1)]
    assert (here["identification"], here["date"]) == ("Maimonides - Mishneh Torah", "1200")
    assert (ticked["identification"], ticked["date"]) == ("Saadya - Tafsir", "1050")
    assert here["about"] == "Two works" and here["catalog"] == 3 and here["read"]           # not read again
    assert _sid(1) in one.chosen and tab._catalog_every_box.checkState() == ON


def test_one_ticked_before_it_was_read_is_read_with_the_list(tab, asked):
    one = _listed(tab, asked, 2)
    one.chosen.tick([dict(one.rows.rows[0], read=False)], True)
    one._described(one._gen, {_sid(1): {"snippet": "shalom", "bib": 2}})
    assert all(row["text"] == "shalom" and row["bib"] == 2 for row in (one.rows.rows[0], one.chosen.rows[_sid(1)]))


def test_a_list_left_before_it_is_read_is_not_ticked(tab, asked, monkeypatch):
    import threading
    one, go = _listed(tab, asked, 3, 7), threading.Event()
    asked.whole = lambda: (go.wait(5), {"data": {"results": _rows(7), "total": 7}})[1]
    tab._catalog_every_box.click()
    tab._catalog_current_domain = "Letters"
    tab._catalog_list_again()
    _answer(asked, _rows(3, 20), 9)
    assert tab._catalog_every_box.isEnabled() and not tab._catalog_wait_label.isVisible()
    tab._catalog_every_box.click()                                   # and this one is waited for
    asked.whole = lambda: {"data": {"results": _rows(9, 20), "total": 9}}
    go.set()
    _until(lambda: len(one.chosen))
    assert list(one.chosen.rows) == [_sid(n) for n in range(20, 29)] and not one._askers


def test_the_selection_cleared_while_the_list_is_read_stays_empty(tab, asked):
    import threading
    one, go = _listed(tab, asked, 3, 7), threading.Event()
    one.tick([one.rows.rows[0]], True)
    asked.whole = lambda: (go.wait(5), {"data": {"results": _rows(7), "total": 7}})[1]
    tab._catalog_every_box.click()
    one.bar.buttons["clear"].click()
    assert tab._catalog_every_box.isEnabled() and not tab._catalog_wait_label.isVisible()
    go.set()
    _until(lambda: not one._askers)
    assert not len(one.chosen)
    tab._catalog_every_box.click()                                   # and it can be asked for again
    _until(lambda: len(one.chosen) == 7)


def test_a_list_that_cannot_be_read_is_said_and_one_too_long_is_not_ticked(tab, asked, monkeypatch):
    one, every = _listed(tab, asked, 3, 7), tab._catalog_every_box

    def fails():
        raise RuntimeError("no catalogue")
    asked.whole = fails
    every.click()
    _until(every.isEnabled)
    assert not len(one.chosen) and "could not be listed" in tab.statusBar().currentMessage()
    monkeypatch.setattr(catalog_browse, "TICK_MOST", 5)
    every.sync()
    assert not every.isEnabled() and every.toolTip() == (
        "This list has 7 shelfmarks. Up to 5 can be selected at once. Narrow the list first.")


@pytest.mark.parametrize("view", ("list", "gallery", "table"))
def test_the_box_over_the_list_leaves_it_where_it_is(tab, asked, view):
    one = _listed(tab, asked, 40)
    one.choose_view(view)
    _turns()
    assert one.shown().verticalScrollBar().value() == 0
    tab._catalog_every_box.click()
    _turns()
    assert len(one.chosen) == 40 and one.shown().verticalScrollBar().value() == 0


def test_a_press_makes_a_manuscript_the_current_one_and_a_line_is_around_it(tab, asked):
    one = _listed(tab, asked, 3)
    for view in (one.lines, one.cards):
        one.choose_view("list" if view is one.lines else "gallery")
        _turns()
        plain = _drawn(view.viewport())
        _press(view, 1, "name")
        assert view.currentIndex().row() == 1 and not len(one.chosen)
        tab._catalog_next_btn.setFocus()                             # the keyboard is elsewhere: still there
        _turns()
        now, rect, dots = _drawn(view.viewport()), view.visualRect(one.rows.index(1)), 0
        for x in range(rect.left() + 12, rect.right() - 12, 7):
            dots += any(now.pixel(x, rect.top() + y) != plain.pixel(x, rect.top() + y) for y in range(8))
        assert dots > 20
        QTest.keyClick(view, Qt.Key.Key_Space)
        assert list(one.chosen.rows) == [_sid(2)]
        one.clear()
        assert not view.currentIndex().isValid() and not len(one.chosen)


def _press_row(tab, one, n):
    """A press in the middle of the manuscript's name, in the view shown."""
    if one.view == "table":
        table = one.table
        QTest.mouseClick(table.viewport(), LEFT, NONE, table.visualItemRect(table.item(n, tab._CAT_COL_LIBRARY)).center())
        _turns()
    else:
        _press(one.shown(), n, "name")


@pytest.fixture
def quick():
    kept = QApplication.doubleClickInterval()
    QApplication.setDoubleClickInterval(120)
    yield
    QApplication.setDoubleClickInterval(kept)


@pytest.mark.parametrize("view", ("list", "gallery", "table"))
def test_a_press_brings_what_can_be_done_with_the_one_pressed(tab, asked, monkeypatch, view):
    done = []
    for name in ("open_page", "browse", "to_list", "to_puzzle"):
        monkeypatch.setattr(catalog_chosen, name, lambda _one, what, *_a, _n=name: done.append((_n, what)))
    one = _listed(tab, asked, 40)
    one.choose_view(view)
    _turns()
    shown, bar = one.shown(), one.bar
    shown.verticalScrollBar().setValue(shown.verticalScrollBar().maximum() // 2)
    _turns()
    at = next(i for i in range(8, 40) if shown.visualRect(shown.model().index(i, 0)).top() > 90)
    place = lambda: shown.viewport().mapToGlobal(shown.visualRect(shown.model().index(at, 0)).topLeft()).y()  # noqa: E731
    before = place()
    _press_row(tab, one, at)
    row = one.rows.rows[at]
    assert bar.isVisible() and bar.name.isVisible() and bar.name.text() == row["shelfmark"] and not bar.count.isVisible()
    assert place() == before and not len(one.chosen) and one.ticked_here() == 0
    assert [b.text().strip() for b in bar.buttons.values()] == ["Browse", "View result", "Add to List", "Puzzle", "Excel", "Clear the selection"]
    for name in ("desk", "view", "list", "puzzle"):
        bar.buttons[name].click()
    assert done == [("browse", row), ("open_page", row["sys_id"]), ("to_list", [row]), ("to_puzzle", [row])]
    QTest.keyClick(shown, Qt.Key.Key_Down)                           # the arrows go on from it
    _until(lambda: bar.name.text() != row["shelfmark"])
    now = one.current
    one.tick([row], True)                                            # one ticked has the bar's place
    assert bar.count.isVisible() and not bar.name.isVisible() and list(one.at_hand().rows) == [row["sys_id"]]
    one.tick([row], False)
    assert bar.name.isVisible() and list(one.at_hand().rows) == [now]
    bar.buttons["clear"].click()
    assert not bar.isVisible() and not shown.currentIndex().isValid() and one.current == ""


@pytest.mark.parametrize("n, row", ((3, 1), (40, 0)))
def test_the_bar_waits_where_it_would_come_between_two_presses(tab, asked, monkeypatch, quick, n, row):
    """A list too short to be scrolled, and the top of a long one: the second press of a double click would
    be on the bar, or on another manuscript."""
    opened = []
    monkeypatch.setattr(catalog_chosen, "open_page", lambda _one, sid: opened.append(sid))
    one = _listed(tab, asked, n)
    at = _center(one.lines, row, "text" if row else "name")
    before = one.lines.visualRect(one.rows.index(row))
    QTest.mouseClick(one.lines.viewport(), LEFT, NONE, at)
    assert not one.bar.isVisible() and one.current == _sid(row + 1)
    assert one.lines.visualRect(one.rows.index(row)) == before
    QTest.mouseDClick(one.lines.viewport(), LEFT, NONE, at)
    assert opened == [_sid(row + 1)]
    _until(one.bar.isVisible)
    assert one.bar.name.text() == one.rows.rows[row]["shelfmark"]
    now = one.lines.visualRect(one.rows.index(row))
    assert now.top() >= 0 and now.height() == before.height()        # none of it is under the bar


def test_the_bars_tooltip_shows_the_words_as_they_are(tab, asked):
    one = _listed(tab, asked, 3)
    one.rows.rows[1]["about"] = 'Letter of Isaac "the elder" & sons'
    one.come_to(_sid(2))
    tip = one.bar.name.toolTip()
    shown = QTextDocumentFragment.fromHtml(tip).toPlainText() if Qt.mightBeRichText(tip) else tip     # as Qt does
    assert shown == 'Letter of Isaac "the elder" & sons'


def test_the_bar_of_one_goes_with_its_page_and_comes_with_the_viewers(tab, asked):
    one = _listed(tab, asked, 40, total=90)
    one.come_to(_sid(3))
    assert one.bar.isVisible()
    tab._catalog_next_btn.click()
    assert not one.bar.isVisible() and one.current == ""             # its page is no longer there
    _answer(asked, _rows(40, 41), 90)
    assert not one.bar.isVisible()
    one.bring_into_view(_sid(45))                                    # what the viewer showed last
    assert one.bar.isVisible() and one.bar.name.text() == one.rows.rows[4]["shelfmark"]
    one.choose_view("table")
    assert tab.catalog_results_table.currentRow() == 4 and one.bar.isVisible()
    tab._catalog_remove_filter("all")
    _answer(asked, _rows(3), 1234)
    assert _begins(tab) and not tab._catalog_start.bar.isVisible()


@pytest.mark.parametrize("view", ("list", "gallery", "table"))
def test_the_bar_comes_over_the_list_and_the_manuscript_ticked_stays_in_its_place(tab, asked, view):
    one = _listed(tab, asked, 40)
    one.choose_view(view)
    _turns()
    shown = one.shown()
    shown.verticalScrollBar().setValue(shown.verticalScrollBar().maximum() // 2)
    _turns()

    def place():
        rect = (shown.visualItemRect(shown.item(20, tab._CAT_COL_SHELF)) if view == "table"
                else shown.visualRect(one.rows.index(20)))
        return shown.viewport().mapToGlobal(rect.topLeft()).y()
    before, room = place(), shown.height()
    one.chosen.tick([one.rows.rows[20]], True)
    _turns()
    assert one.bar.isVisible() and shown.height() < room
    assert one.bar.mapToGlobal(QPoint()).y() < shown.mapToGlobal(QPoint()).y()
    assert place() == before
    one.chosen.clear()
    _turns()
    assert not one.bar.isVisible() and place() == before


def test_the_list_stays_where_it_is_when_the_bar_goes_from_two_lines_to_one(tab, asked):
    """With nothing ticked its words are fewer, and one line is enough for them: at the widths where
    that is so, clearing moved the list by that line."""
    one, on_two = _listed(tab, asked, 40), 0
    shown = one.shown()
    place = lambda: shown.viewport().mapToGlobal(shown.visualRect(one.rows.index(20)).topLeft()).y()  # noqa: E731
    for width in range(1000, 1500, 50):
        tab.panel.resize(width, 700)
        _turns()
        shown.verticalScrollBar().setValue(shown.verticalScrollBar().maximum() // 2)
        _turns()
        one.chosen.tick(one.rows.rows[18:21], True)
        _turns()
        ticked = place()
        on_two += one.bar.height() > 1.5 * one.bar.count.height()
        one.chosen.tick(one.rows.rows[18:20], False)
        _turns()
        assert place() == ticked, width
        one.chosen.clear()
        _turns()
        assert not one.bar.isVisible() and place() == ticked, width
    assert on_two


def test_sorting_the_table_keeps_each_tick_on_its_manuscript(tab, asked):
    one, table = _listed(tab, asked, 4), tab.catalog_results_table
    one.chosen.tick([one.rows.rows[0]], True)
    table.sortItems(tab._CAT_COL_SHELF, Qt.SortOrder.DescendingOrder)
    ticked = [table.item(i, tab._CAT_COL_SHELF).data(catalog_list.ROW) for i in range(4)
              if table.item(i, tab._CAT_COL_SHELF).checkState() == ON]
    assert ticked == [_sid(1)]
    table.item(0, tab._CAT_COL_SHELF).setCheckState(ON)
    assert list(one.chosen.rows) == [_sid(1), table.item(0, tab._CAT_COL_SHELF).data(catalog_list.ROW)]


# -- what is done with the ones ticked ----------------------------------------------------------

@pytest.fixture
def ticked(tab, asked):
    one = _listed(tab, asked, 5)
    one.tick([one.rows.rows[i] for i in (3, 0, 1)], True)            # in this order
    return one


THREE = [_sid(4), _sid(1), _sid(2)]


@pytest.fixture
def desk(tab, monkeypatch):
    """The Reading Desk's doors, and what went through them."""
    from shared.shelfmark_tree_limits import SelectionLimit
    said = SimpleNamespace(new=[], joined=[], tab=[], limit=SelectionLimit(max_items=30))
    tab.browse_tab, tab.browse_reading_desk_active = "browse", False
    tab.browse_reading_desk_state = SimpleNamespace(entries=[1, 2])
    tab._browse_rd_preloaded = None
    tab._shelf_choice_limit = lambda: said.limit
    tab._browse_rd_preload = lambda ids: {"read": list(ids)}
    tab._browse_enter_reading_desk = lambda entries: said.new.append((entries, tab._browse_rd_preloaded))
    tab._browse_rd_take_from_shelf = lambda entries, label: said.joined.append([e["sys_id"] for e in entries])
    tab._set_active_tab = said.tab.append
    return said


def test_the_reading_desk_opens_the_ticked_in_their_order(tab, ticked, desk):
    ticked.bar.buttons["desk"].click()
    (entries, preloaded), = desk.new
    assert [(e["sys_id"], e["sequence_order"]) for e in entries] == list(zip(THREE, range(3)))
    assert preloaded == {"read": THREE} and tab._browse_rd_preloaded is None
    assert desk.tab == ["browse"] and len(ticked.chosen) == 3        # they stay ticked


def test_a_desk_takes_what_its_pages_leave_room_for_and_the_rest_is_said(tab, ticked, desk):
    from shared.shelfmark_tree_limits import SelectionLimit
    desk.limit = SelectionLimit(max_items=2)
    ticked.bar.buttons["desk"].click()
    assert [e["sys_id"] for e in desk.new[0][0]] == THREE[:2]
    assert "2" in tab.statusBar().currentMessage()


@pytest.mark.parametrize("pages, go", ((600, 1), (400, 2), (1100, 0)))
def test_a_new_desk_counts_the_images_it_has_just_read_of(tab, ticked, desk, pages, go):
    """Until their image lists are read each counts as two pages: a desk could open with more than it holds."""
    from shared.shelfmark_tree_limits import READING_DESK_MAX_PAGES, SelectionLimit
    images = {}
    desk.limit = SelectionLimit(max_items=30, max_pages=READING_DESK_MAX_PAGES, pages_of=lambda sid: images.get(sid, 2))
    tab._browse_rd_preload = lambda ids: images.update(dict.fromkeys(ids, pages)) or {"read": list(ids)}
    ticked.bar.buttons["desk"].click()
    assert [e["sys_id"] for entries, _read in desk.new for e in entries] == THREE[:go]
    assert "1,000" in tab.statusBar().currentMessage() and tab._browse_rd_preloaded is None
    assert desk.tab == (["browse"] if go else [])


def test_one_alone_is_opened_and_what_cannot_take_as_many_is_off(tab, asked, desk, monkeypatch):
    one = _listed(tab, asked, 40)
    buttons, went = one.bar.buttons, []
    monkeypatch.setattr(catalog_chosen, "browse", lambda _one, row: went.append(("browse", row["sys_id"])))
    monkeypatch.setattr(catalog_chosen, "go_through", lambda _one, sid="": went.append(("view", sid)))
    monkeypatch.setattr(tab, "LIST_SHELF_MAX", 35, raising=False)
    one.tick(one.rows.rows[:1], True)
    assert (buttons["desk"].text(), buttons["view"].text()) == ("Browse", "View result")
    buttons["desk"].click()
    buttons["view"].click()
    assert went == [("browse", _sid(1)), ("view", "")]
    for many, off in ((2, []), (15, []), (16, ["puzzle"]), (30, ["puzzle"]), (31, ["desk", "puzzle"]),
                      (36, ["desk", "list", "puzzle"])):
        one.tick(one.rows.rows[:many], True)
        assert (buttons["desk"].text(), buttons["view"].text()) == ("Open in the Reading Desk", "Go through them")
        assert [name for name in ("desk", "view", "list", "puzzle", "excel") if not buttons[name].isEnabled()] == off
    assert buttons["puzzle"].toolTip() == "Up to 15 shelfmarks can go to the Puzzle at once. 36 are selected."
    assert "30" in buttons["desk"].toolTip() and not buttons["view"].toolTip()


def _items(panel):
    """Each list in the panel: its words, its number, its state, and its manuscripts that are ticked."""
    tree = panel.tree
    return [(item.text(0), item.text(1), item.checkState(0),
             [item.child(i).text(0) for i in range(item.childCount()) if item.child(i).checkState(0) == ON])
            for item in map(tree.topLevelItem, range(tree.topLevelItemCount()))]


def test_the_number_opens_the_ticked_under_the_list_each_was_ticked_in(tab, asked, monkeypatch):
    one, opened = _listed(tab, asked, 3), []
    monkeypatch.setattr(catalog_chosen, "go_through", lambda _one, sid="": opened.append(sid))
    one.tick(one.rows.rows[:2], True)
    tab._catalog_current_domain = "Letters"
    tab._catalog_list_again()
    _answer(asked, _rows(3, 2), 3)                                   # 2, ticked already, and two others
    one.tick(one.rows.rows, True)
    names = {n: one.chosen.rows[_sid(n)]["shelfmark"] for n in range(1, 5)}
    one.bar.count.click()
    panel, whole = one.bar.count.panel, "All the shelfmarks"
    assert panel.isVisible() and panel.acts is None                  # what is done with them is on the bar it is of
    assert _items(panel) == [(whole, "2", ON, [names[1], names[2]]), ("Domain: Letters", "2", ON, [names[3], names[4]])]
    letters = panel.tree.topLevelItem(1)
    letters.child(0).setCheckState(0, OFF)
    assert _sid(3) not in one.chosen and _items(panel)[1] == ("Domain: Letters", "1", SOME, [names[4]])
    panel.tree.topLevelItem(0).setCheckState(0, OFF)                 # a whole list
    assert list(one.chosen.rows) == [_sid(4)] and _items(panel)[0] == (whole, "0", OFF, [])
    assert one.bar.count.shown_label() == "1 selected"
    letters.setCheckState(0, OFF)
    assert not len(one.chosen) and panel.isVisible()                 # still there, to be ticked again
    letters.child(0).setCheckState(0, ON)
    assert list(one.chosen.lists()) == [one.named()] and list(one.chosen.rows) == [_sid(3)]
    _twice(panel.tree, letters.child(0))
    assert opened == [_sid(3)]
    _turns()
    one.bar.count.click()
    one.bar.count.panel.clear.click()
    assert not len(one.chosen)


def _twice(tree, item, at=lambda rect: rect.center()):
    """A double click on *item*, as Windows sends it."""
    for event in (QTest.mouseClick, QTest.mouseDClick):
        event(tree.viewport(), LEFT, NONE, at(tree.visualItemRect(item)))


def test_one_unticked_in_the_panel_opens_by_itself_and_its_box_opens_nothing(tab, asked, viewer):
    """It stays there to be ticked again, and is not among the ones ticked: nothing opened."""
    one = _listed(tab, asked, 3)
    one.tick(one.rows.rows, True)
    one.bar.count.click()
    tree = one.bar.count.panel.tree
    child = tree.topLevelItem(0).child(1)
    _twice(tree, child, lambda rect: QPoint(rect.left() + 10, rect.center().y()))
    assert viewer.now is None and tree.isVisible()                   # on the box
    child.setCheckState(0, OFF)
    _twice(tree, child)
    dialog = viewer.now
    assert dialog.current_sys_id == _sid(2) and [r["display"]["id"] for r in dialog.all_results] == [_sid(2)]
    assert _count(dialog) == "1 of 1 shelfmarks" and list(one.chosen.rows) == [_sid(1), _sid(3)]
    assert not dialog.through.box.isChecked() and not dialog.btn_res_next.isEnabled()
    dialog.through.box.click()
    assert _sid(2) in one.chosen and list(one.chosen.lists()) == [one.named()]       # under its own list again
    dialog.close()


def test_a_long_choice_is_shown_by_its_lists_and_the_panel_holds_what_is_in_it(tab, asked, monkeypatch):
    monkeypatch.setattr(catalog_chosen, "SHOWN_AT_ONCE", 5)
    one = _listed(tab, asked, 6)
    one.tick(one.rows.rows, True)
    one.bar.count.click()
    panel = one.bar.count.panel
    item, low = panel.tree.topLevelItem(0), panel.height()
    assert not item.childCount() and item.text(1) == "6"
    item.setExpanded(True)
    assert item.childCount() == 6 and panel.height() > low
    for acts in (False, True):
        one.bar.count._with_acts = acts
        one.bar.count.click()
        _turns()
        panel = one.bar.count.panel
        assert panel.tree.geometry().bottom() < panel.clear.mapTo(panel, QPoint()).y()
        assert panel.rect().contains(panel.clear.mapTo(panel, panel.clear.rect().bottomRight()))
        if acts:
            assert all(b.mapTo(panel, b.rect().bottomLeft()).y() < panel.tree.y() for b in panel.acts.buttons.values())
        panel.close()
        _turns()


@pytest.mark.parametrize("rtl", (False, True))
def test_the_ones_ticked_are_said_with_their_titles(tab, asked, rtl):
    one = _listed(tab, asked, 3)
    if rtl:
        tab.panel.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    one.rows.rows[0].update(identification="Rashi - Berakhot", title="A commentary")
    one.rows.rows[1].update(identification="", title="\u05db\u05ea\u05d5\u05d1\u05d4 " * 40)
    one.rows.rows[2].update(identification="", title="")
    one.tick(one.rows.rows, True)
    one.bar.count.click()
    _turns()
    panel = one.bar.count.panel
    tree, said = panel.tree, catalog_list.Titled.TITLE
    items = [panel.tree.topLevelItem(0).child(i) for i in range(3)]
    assert [bool(item.data(0, said)) for item in items] == [True, True, False]
    assert items[0].data(0, said) == "Rashi - Berakhot" and items[0].text(0) == one.rows.rows[0]["shelfmark"]
    drawn = _drawn(tree.viewport())
    items[1].setData(0, said, "")
    bare, line = _drawn(tree.viewport()), tree.visualItemRect(items[1])
    changed = [x for x in range(line.left(), line.right()) if any(
        drawn.pixel(x, y) != bare.pixel(x, y) for y in range(line.top(), line.bottom()))]
    words = tree.fontMetrics().horizontalAdvance(items[1].text(0))
    assert changed and line.left() <= changed[0] and changed[-1] <= line.right()
    assert changed[-1] - changed[0] > line.width() / 3 and changed[-1] - changed[0] < line.width() - words      # beside it
    panel.close()


def test_what_was_ticked_before_is_in_sight_on_the_page_it_begins_with(tab, asked):
    one = _listed(tab, asked, 3)
    one.tick(one.rows.rows, True)
    tab._catalog_remove_filter("all")
    _answer(asked, _rows(3), 1234)
    bar = tab._catalog_start.bar
    assert _begins(tab) and bar.isVisible() and bar.count.shown_label() == "3 selected"
    bar.buttons["clear"].click()
    assert not bar.isVisible() and not len(one.chosen)


@pytest.mark.parametrize("press, new, joined", (("Add to it", 0, 1), ("Open a new one instead", 1, 0), ("Cancel", 0, 0)))
def test_a_desk_already_open_is_asked_about(tab, ticked, desk, monkeypatch, press, new, joined):
    tab.browse_reading_desk_active, asked_of = True, []

    def answer(box):
        asked_of.append(box.text())
        next(b for b in box.buttons() if b.text().replace("&", "") == press).click()
    monkeypatch.setattr(QMessageBox, "exec", answer)
    ticked.bar.buttons["desk"].click()
    assert len(asked_of) == 1 and "2" in asked_of[0]
    assert (len(desk.new), desk.joined) == (new, [THREE] * joined)
    assert desk.tab == ["browse"] * (new + joined)


def test_the_ticked_go_to_a_list_and_the_stars_are_drawn_again(tab, ticked, monkeypatch):
    menus = []
    tab.show_add_to_list_menu = lambda items, source, anchor_widget: menus.append((items, source, anchor_widget))
    ticked.bar.buttons["list"].click()
    assert menus == [([{"sys_id": sid} for sid in THREE], "catalog", ticked.bar.buttons["list"])]
    _press(ticked.lines, 4, "star")                                  # one of the list's own: at the pointer
    assert menus[-1] == ([{"sys_id": _sid(5)}], "catalog", None)


def test_the_ticked_go_to_the_puzzle(tab, ticked, monkeypatch):
    taken = []
    monkeypatch.setattr(shelf, "shelf_tree_service", lambda: "service")
    tab._puzzle_window = SimpleNamespace(take_entries_from_shelf=lambda rows, service: taken.append(
        ([r["sys_id"] for r in rows], service)) or True)
    tab._open_puzzle_window = lambda: None
    ticked.bar.buttons["puzzle"].click()
    assert taken == [(THREE, "service")]


def _excel(tab, ticked, monkeypatch, path):
    """What the file is saved under: the name offered, then *path*, given instead of it."""
    offered = []
    tab._default_report_path = lambda hint, fallback: f"{hint}.txt"
    monkeypatch.setattr(catalog_chosen.QFileDialog, "getSaveFileName", lambda _win, _title, start, _kinds: (
        offered.append(start), (path, ""))[1])
    ticked.bar.buttons["excel"].click()
    return offered


def test_the_excel_file_has_each_manuscript_with_what_is_known_of_it(tab, ticked, monkeypatch, tmp_path):
    from openpyxl import load_workbook
    asked = []
    monkeypatch.setattr(catalog_list, "row_details", lambda ids, *_a, chars=0, **_k: asked.append(chars) or {
        sid: {"title": "", "description": f"=about {sid}", "snippet": "\u05e9\u05dc\u05d5\u05dd", "pages": 6, "pgp": True,
              "credit": TextCredit("pgp", "S. D. Goitein") if sid == _sid(4) else None} for sid in ids})
    ticked.chosen.of[_sid(1)] = ("Domain: \u2068Letters\u2069, Library: CUL", "Letters \u00b7 CUL")
    shown, folder = [], []
    tab._save_last_folder, tab._show_export_saved_dialog = folder.append, shown.append
    path = str(tmp_path / "out.xlsx")
    assert _excel(tab, ticked, monkeypatch, path) == ["Browse by Identification Letters \u00b7 CUL 3 shelfmarks.xlsx"]
    assert ticked.bar.buttons["excel"].text().startswith("Cancel (")
    _until(lambda: shown)
    assert ticked.bar.buttons["excel"].text() == "Excel" and shown == folder == [path]
    book = load_workbook(io.BytesIO((tmp_path / "out.xlsx").read_bytes()))
    sheet, credits = book.worksheets
    lines = list(sheet.iter_rows(values_only=True))
    assert lines[0] == tuple(genizah_core.tr(name) for _k, name, _w, _r in catalog_excel.COLUMNS)
    assert [line[-1] for line in lines[1:]] == THREE
    first, second = (dict(zip([key for key, *_ in catalog_excel.COLUMNS], line)) for line in lines[1:3])
    assert asked[-1] == catalog_excel.TEXT_CHARS and (first["pages"], first["pgp"], first["printed"]) == (6, "Yes", None)
    assert first["library"] == "Cambridge University Library" and first["text"] == "\u05e9\u05dc\u05d5\u05dd" and first["date"] == "1050"
    assert first["about"].endswith(f"about {_sid(4)}") and not first["about"].startswith("=")
    where = [key for key, *_ in catalog_excel.COLUMNS].index("link") + 1
    for i, sid in enumerate(THREE, 2):
        link = sheet.cell(i, where)
        assert link.value.endswith(sid) and link.hyperlink.target == link.value and link.font.underline == "single"
    assert sheet.cell(2, 1).hyperlink is None
    assert (first["source"], second["source"]) == ("PGP edition (S. D. Goitein)", None)
    assert (first["of"], second["of"]) == ("All the shelfmarks", "Domain: Letters, Library: CUL")
    said = "\n".join(str(line[0]) for line in credits.iter_rows(values_only=True))
    assert "Princeton Geniza Project (1)" in said and "zenodo.17734473" not in said      # the texts' own credits
    looks = [sheet.cell(2, i).alignment for i in range(1, len(catalog_excel.COLUMNS) + 1)]
    assert [look.horizontal for look in looks] == ["right" if reads == "rtl" else "left" for *_r, reads in catalog_excel.COLUMNS]
    assert all(look.wrap_text for look in looks) and sheet.cell(1, 1).font.bold and not sheet.cell(2, 1).font.bold
    assert sheet.freeze_panes == "A2" and sheet.column_dimensions["G"].width == 80
    said = [line[0] for line in credits.iter_rows(values_only=True)]
    assert said[:2] == ["Selected in: All the shelfmarks (2)", "Selected in: Domain: Letters, Library: CUL (1)"]
    assert credits.max_row > 3 and credits.title == "Credits and Info"      # as in the other Excel files


def test_the_excel_file_of_the_one_pressed_has_it_alone(tab, asked, monkeypatch, tmp_path):
    from openpyxl import load_workbook
    one, shown = _listed(tab, asked, 40), []
    monkeypatch.setattr(catalog_list, "row_details", lambda ids, *_a, **_k: {})
    tab._save_last_folder, tab._show_export_saved_dialog = lambda _p: None, shown.append
    one.come_to(_sid(7))
    path = tmp_path / "one.xlsx"
    assert _excel(tab, one, monkeypatch, str(path)) == [f"{one.rows.rows[6]['shelfmark']}.xlsx"]
    _until(lambda: shown)
    lines = list(load_workbook(io.BytesIO(path.read_bytes())).worksheets[0].iter_rows(values_only=True))
    assert [line[-1] for line in lines[1:]] == [_sid(7)] and not len(one.chosen)


def test_an_excel_file_can_be_stopped_and_one_that_cannot_be_read_is_said(tab, ticked, monkeypatch, tmp_path):
    import threading
    path, go, said = tmp_path / "out.xlsx", threading.Event(), []
    monkeypatch.setattr(catalog_excel, "STEP", 1)
    monkeypatch.setattr(catalog_excel, "reader", lambda *_a: lambda ids: (go.wait(5), {})[1])
    _excel(tab, ticked, monkeypatch, str(path))
    ticked.bar.buttons["excel"].click()                              # Cancel
    go.set()
    _until(lambda: ticked.excel.at is None)
    _turns()
    assert not path.exists() and ticked.bar.buttons["excel"].text() == "Excel"

    go.clear()                                                       # and while the file itself is made, the last of it
    made = threading.Event()
    monkeypatch.setattr(catalog_excel, "reader", lambda *_a: lambda ids: {})
    monkeypatch.setattr(catalog_excel, "workbook", lambda *_a: (made.set(), go.wait(5), b"made")[2])
    _excel(tab, ticked, monkeypatch, str(path))
    _until(made.is_set)
    ticked.excel.stop()
    go.set()
    _until(lambda: ticked.excel.at is None)
    assert not path.exists()

    def fails(_ids):
        raise RuntimeError("no catalogue")
    monkeypatch.setattr(catalog_excel, "reader", lambda *_a: fails)
    monkeypatch.setattr(catalog_excel.QMessageBox, "critical", lambda _win, _title, text: said.append(text))
    _excel(tab, ticked, monkeypatch, str(path))
    _until(lambda: said)
    assert "no catalogue" in said[0] and not path.exists() and ticked.excel.at is None


def test_the_files_name_says_what_is_in_it(tab, ticked):
    name = lambda: catalog_excel.suggested_name(ticked.chosen)  # noqa: E731
    assert name() == "Browse by Identification 3 shelfmarks"
    for i, sid in enumerate(THREE):
        ticked.chosen.of[sid] = (f"Domain: {i}", f"D{i}")
    assert name() == "D0 D1 D2 3 shelfmarks"
    ticked.tick([ticked.rows.rows[4]], True)
    ticked.chosen.of[_sid(5)] = ("Domain: 9", "D9")
    assert name() == "Browse by Identification 4 shelfmarks"         # too many lists to name
    ticked.chosen.clear()
    ticked.tick([ticked.rows.rows[4]], True)
    assert name() == ticked.rows.rows[4]["shelfmark"]


# -- the list gone through in the viewer --------------------------------------------------------

class _ViewerMeta:
    nli_cache: dict = {}

    def parse_full_id_components(self, header):
        return {"sys_id": header or None, "fl_id": None, "p_num": 1, "ie_id": None}

    def get_meta_for_id(self, sid):
        return f"T-S {sid[-8:-6]}", ""

    def get_library_for_id(self, sid):
        return "CUL"


@pytest.fixture
def viewer(tab, monkeypatch):
    """``viewer.now``: the real viewer the list opened; its page read answers None, so nothing is fetched."""
    made = SimpleNamespace(now=None, numbers={})
    real = rd.ResultDialog.load_result_by_index
    monkeypatch.setattr(shelf, "_tile_numbers", {})
    monkeypatch.setattr(shelf, "read_tile_number", lambda sid, _meta: made.numbers.get(sid, 0))

    def show(results, index, filter_summary=None, through=None):
        monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", lambda self, i: None)
        searcher = MagicMock()
        searcher.get_browse_page.return_value = None
        dialog = made.now = rd.ResultDialog(MagicMock(), results, index, _ViewerMeta(), searcher)
        monkeypatch.setattr(rd.ResultDialog, "load_result_by_index", real)
        dialog.current_sys_id = results[index]["display"]["id"]      # as the result's own load does
        dialog._preload_next_result = lambda _i: None                # it starts a thread
        dialog.through = through
        through.attach(dialog)
        return dialog
    tab._show_result_dialog = show
    yield made
    if made.now is not None:
        made.now.deleteLater()


def _count(dialog):
    return dialog.lbl_res_count.text()


def _open(tab, asked, viewer, at, n=3, total=7):
    tab._CATALOG_PAGE_SIZE = 3
    one = _listed(tab, asked, n, total)
    catalog_chosen.open_page(one, _sid(at))
    return one, viewer.now


def test_the_viewer_says_the_place_in_the_whole_list_and_ticks(tab, asked, viewer):
    one, dialog = _open(tab, asked, viewer, 2)
    through = dialog.through
    assert _count(dialog) == "2 of 7 shelfmarks" and through.strip.now == _sid(2)
    assert through.box.text() == "Select this one" and not through.box.isChecked() and through.ticked.isHidden()
    through.box.click()
    assert list(one.chosen.rows) == [_sid(2)] and not through.ticked.isHidden()
    assert through.ticked.shown_label() == "1 selected" and one.chosen.of[_sid(2)] == one.named()
    dialog.navigate_results(1)
    assert _count(dialog) == "3 of 7 shelfmarks" and not through.box.isChecked()
    one.chosen.tick([one.rows.rows[2]], True)                        # in the list behind
    assert through.box.isChecked()


def test_the_number_in_the_viewer_opens_the_ticked_and_what_is_done_with_them(tab, asked, viewer, desk):
    one, dialog = _open(tab, asked, viewer, 2)
    dialog.show()
    one.tick(one.rows.rows[:2], True)
    dialog.through.ticked.click()
    panel, front = dialog.through.ticked.panel, []
    assert panel.isVisible() and [n for *_said, n in _items(panel)] == [[r["shelfmark"] for r in one.rows.rows[:2]]]
    tab.raise_, tab.activateWindow = lambda: front.append("raised"), lambda: front.append("active")
    panel.acts.buttons["desk"].click()
    assert [e["sys_id"] for e in desk.new[0][0]] == [_sid(1), _sid(2)] and front == ["raised", "active"]
    _turns()
    dialog.through.ticked.click()
    dialog.through.ticked.panel.tree.topLevelItem(0).setCheckState(0, OFF)
    assert not dialog.through.box.isChecked() and dialog.through.ticked.isHidden()


def test_the_pictures_over_the_viewer_can_be_hidden_and_stay_so(tab, asked, viewer, monkeypatch):
    kept = {}
    monkeypatch.setattr(genizah_core, "load_app_config", lambda: dict(kept))
    monkeypatch.setattr(genizah_core, "save_app_config", kept.update)
    _one, dialog = _open(tab, asked, viewer, 2)
    through = dialog.through
    through._shown = True                                            # whatever the screen here has room for
    through._make_small(False)
    assert not through.strip.isHidden() and through.fold.text() == "Hide the images of the list"
    through.fold.click()
    assert through.strip.isHidden() and through.fold.text() == "Show the images of the list" and not through.title.isHidden()
    dialog.deleteLater()
    _one, dialog = _open(tab, asked, viewer, 1)                      # the next time
    assert dialog.through.strip.isHidden()
    dialog.through.fold.click()
    assert not dialog.through.strip.isHidden()
    dialog.btn_compact_toggle.click()                                # the viewer made small hides them, whatever is kept
    assert dialog.through.strip.isHidden() and dialog.through.head.isHidden()
    dialog.btn_compact_toggle.click()
    assert not dialog.through.strip.isHidden() and not dialog.through.head.isHidden()


def test_after_the_pages_last_comes_the_next_pages_first(tab, asked, viewer):
    one, dialog = _open(tab, asked, viewer, 3)
    assert dialog.btn_res_next.isEnabled()
    before = len(asked)
    dialog.navigate_results(1)
    assert len(asked) == before + 1 and asked[-1]["offset"] == 3 and not dialog.btn_res_next.isEnabled()
    dialog.navigate_results(1)                                       # asked for once
    assert len(asked) == before + 1
    _answer(asked, _rows(3, 4), 7)
    assert _count(dialog) == "4 of 7 shelfmarks" and dialog.through.strip.now == _sid(4)
    dialog.navigate_results(-1)                                      # and back
    assert asked[-1]["offset"] == 0
    _answer(asked, _rows(3), 7)
    assert _count(dialog) == "3 of 7 shelfmarks" and one.rows.rows[0]["sys_id"] == _sid(1)


def test_the_next_page_does_not_take_a_correction_begun_while_it_was_awaited(tab, asked, viewer):
    _one, dialog = _open(tab, asked, viewer, 3)
    dialog.navigate_results(1)
    dialog._rd_toggle_edit_mode()
    dialog.text_ms.setPlainText("typed and not saved")
    _answer(asked, _rows(3, 4), 7)
    assert dialog._rd_edit_mode and dialog.text_ms.toPlainText() == "typed and not saved"
    assert _count(dialog) == "3 of 7 shelfmarks" and dialog.btn_res_next.isEnabled()
    dialog._rd_cancel_edit()
    dialog.navigate_results(1)                                       # asked again, it comes
    _answer(asked, _rows(3, 4), 7)
    assert _count(dialog) == "4 of 7 shelfmarks"


def test_the_first_and_the_last_of_the_list_are_its_ends(tab, asked, viewer):
    _one, dialog = _open(tab, asked, viewer, 1)
    assert not dialog.btn_res_prev.isEnabled()
    dialog.through._first = 4                                        # the last page: 5 to 7
    dialog.through.shown(2)
    assert not dialog.btn_res_next.isEnabled() and dialog.btn_res_prev.isEnabled()


def test_another_list_behind_ends_the_way_through_at_its_page(tab, asked, viewer):
    _one, dialog = _open(tab, asked, viewer, 3)
    tab._catalog_text_all = ["ketubba"]
    tab._catalog_list_again()
    _answer(asked, _rows(3, 40), 7)
    assert _count(dialog) == "3 of 7 shelfmarks"                     # what is shown stays
    before = len(asked)
    dialog.navigate_results(1)
    assert len(asked) == before and dialog.current_result_idx == 2


def test_a_page_that_does_not_come_leaves_the_viewer_where_it_is(tab, asked, viewer):
    _one, dialog = _open(tab, asked, viewer, 3)
    dialog.navigate_results(1)
    asked.answer({"data": {"error": "x"}})
    _turns()
    assert dialog.current_result_idx == 2 and dialog.btn_res_next.isEnabled()        # to try again


def test_the_strip_shows_the_neighbours_and_a_press_goes_there(tab, asked, viewer):
    one, dialog = _open(tab, asked, viewer, 1)
    strip = dialog.through.strip
    strip.setVisible(True)                                           # as on a screen with room for it
    dialog.resize(1100, 700)
    dialog.show()
    _turns()
    band = dialog.through.band
    assert dialog.layout().itemAt(0).widget() is band and band.isAncestorOf(dialog.nav_bar) and band.isAncestorOf(strip)
    assert dialog.through.title.isVisible() and dialog.through.title.full_text == "All the shelfmarks"
    assert strip.flow() == QListView.Flow.LeftToRight and strip.model().rowCount() == 3
    _press(strip, 2, "picture")
    assert dialog.current_result_idx == 2 and strip.now == _sid(3)
    _press(strip, 0, "tick")
    assert list(one.chosen.rows) == [_sid(1)] and dialog.current_result_idx == 2
    dialog.btn_compact_toggle.click()
    assert not strip.isVisible() and not dialog.through.title.isVisible()       # made small: the text's room
    assert dialog.nav_bar.isVisible()
    dialog.close()
    _turns()
    assert one.lines.currentIndex().row() == 2                       # the one shown last


def test_a_manuscript_opens_on_the_image_of_its_picture(tab, asked, viewer, monkeypatch):
    """A microfilm's picture is its middle image: the viewer opened on the START target before it."""
    shelf._tile_numbers.update({_sid(1): 9, _sid(2): 1, _sid(3): 4})
    tab.searcher = SimpleNamespace(get_browse_page=lambda sid, p_num: {"full_header": f"{sid}_P{p_num}"} if sid != _sid(3) else None)
    _one, dialog = _open(tab, asked, viewer, 1)
    assert dialog.all_results[0]["raw_header"] == f"{_sid(1)}_P9"
    dialog.navigate_results(1)
    assert dialog.all_results[1]["raw_header"] == ""                 # its first: as any result without a page
    dialog.navigate_results(1)
    assert dialog.all_results[2]["raw_header"] == ""                 # no such page in the texts
    dialog.all_results[0]["raw_header"] = "turned"                   # the viewer keeps the page turned to there
    dialog.navigate_results(-1)
    dialog.navigate_results(-1)
    assert dialog.all_results[0]["raw_header"] == f"{_sid(1)}_P9"


def test_a_manuscript_without_text_opens_on_the_image_of_its_picture_too(tab, asked, viewer, monkeypatch):
    """The search engine's own answer for one: its page has a number and no header."""
    from shared.metadata_manager import MetadataManager
    from shared.search_engine import SearchEngine
    went = []
    monkeypatch.setattr(_ViewerMeta, "parse_full_id_components", MetadataManager.parse_full_id_components)
    monkeypatch.setattr(rd.ResultDialog, "load_page", lambda self, offset=0, target=None: went.append(target))
    shelf._tile_numbers.update({_sid(1): 6, _sid(2): 5, _sid(3): 1})
    tab.searcher = SearchEngine.__new__(SearchEngine)
    tab.searcher.meta_mgr, tab.searcher._load_browse_map = tab.meta_mgr, dict
    page = tab.searcher.get_browse_page(_sid(1), p_num=6)
    assert page["metadata_only"] and not page["full_header"]
    _one, dialog = _open(tab, asked, viewer, 1)
    dialog.load_result_by_index(0)
    for by in (1, 1, -1):
        dialog.navigate_results(by)
    assert went == [6, 5, 1, 5] and dialog.current_sys_id == _sid(2)


def test_the_viewer_moves_to_the_pictured_image_when_its_number_comes(tab, asked, viewer, monkeypatch):
    went = []
    monkeypatch.setattr(rd.ResultDialog, "load_page", lambda self, offset=0, target=None: went.append(target))
    viewer.numbers = {_sid(1): 2, _sid(2): 1}
    _one, dialog = _open(tab, asked, viewer, 1)
    _until(lambda: went == [2])
    through, now = dialog.through, dialog.through._asks
    through._pictured(now - 1, 2)                                    # of a manuscript no longer shown
    dialog.current_internal_idx = 1
    through._pictured(now, 2)                                        # the reader has turned a page
    dialog.current_internal_idx, dialog._rd_edit_mode = 0, True
    through._pictured(now, 2)                                        # or is correcting this one
    dialog._rd_edit_mode = False
    dialog.current_sys_id = _sid(9)
    through._pictured(now, 2)                                        # or went on to the next on the shelf
    dialog.current_sys_id = _sid(1)
    through._pictured(now, 0)                                        # not known
    through._pictured(now, OSError())
    assert went == [2]
    through._pictured(now, 3)
    assert went == [2, 3]


def test_a_number_that_comes_after_the_page_turned_moves_no_other_manuscript(tab, asked, viewer, monkeypatch):
    """On the list's next page the results are counted from the first again."""
    went, asks = [], []
    monkeypatch.setattr(rd.ResultDialog, "load_page", lambda self, offset=0, target=None: went.append(target))
    monkeypatch.setattr(shelf._Loads, "request", lambda self, gen, _fn: asks.append(gen))
    _one, dialog = _open(tab, asked, viewer, 1)
    first = asks[-1]
    dialog.navigate_results(2)
    dialog.navigate_results(1)
    _answer(asked, _rows(3, 4), 7)
    assert _count(dialog) == "4 of 7 shelfmarks" and dialog.current_result_idx == 0
    dialog.through._pictured(first, 5)
    assert 5 not in went
    dialog.through._pictured(dialog.through._asks, 5)
    assert went[-1] == 5


def test_the_box_in_the_viewer_is_of_the_manuscript_shown(tab, asked, viewer):
    """Next image after a manuscript's last goes on to the next on the shelf, whatever the list has there."""
    one, dialog = _open(tab, asked, viewer, 1)
    through, page = dialog.through, {"p_num": 1, "total_pages": 1, "internal_index": 0, "full_header": "", "text": ""}
    dialog._rd_update_joins_menu = lambda *_a: None                  # it reads the window's data
    dialog.meta_mgr.fetch_nli_data = lambda _sid: {}
    dialog.load_result_by_index(0)
    one.chosen.tick([one.rows.rows[0]], True)
    assert through.box.isChecked() and not through.box.isHidden()
    dialog.searcher.get_browse_page.return_value = dict(page, sys_id=_sid(3))       # in the list, further on
    dialog.load_page(offset=1)
    assert dialog.current_sys_id == _sid(3) and not through.box.isHidden() and not through.box.isChecked()
    through.box.click()
    assert list(one.chosen.rows) == [_sid(1), _sid(3)]
    dialog.searcher.get_browse_page.return_value = dict(page, sys_id=_sid(80))      # not in it
    dialog.load_page(offset=1)
    assert through.box.isHidden()
    dialog.searcher.get_browse_page.return_value = None
    dialog.navigate_results(1)
    assert _count(dialog) == "2 of 7 shelfmarks" and not through.box.isHidden() and not through.box.isChecked()


def test_the_ticked_alone_are_gone_through(tab, ticked, viewer):
    ticked.bar.buttons["view"].click()
    dialog = viewer.now
    assert _count(dialog) == "1 of 3 selected" and [r["display"]["id"] for r in dialog.all_results] == THREE
    assert dialog.through.title.full_text == "The shelfmarks you selected"
    dialog.navigate_results(1)
    dialog.navigate_results(1)
    assert _count(dialog) == "3 of 3 selected" and not dialog.btn_res_next.isEnabled()
    dialog.through.box.click()                                       # untick it here: still gone through
    assert len(ticked.chosen) == 2 and dialog.through.strip.model().rowCount() == 3


def test_a_shelfmark_opened_from_the_viewer_is_not_of_the_list(tab, asked, viewer):
    _one, dialog = _open(tab, asked, viewer, 2, total=3)
    dialog.all_results.append({"raw_header": "9", "full_text": "", "display": {"id": "9", "shelf": "X", "img": "1"}})
    dialog.current_result_idx = 3
    dialog.load_result_by_index(3)
    assert "3" not in _count(dialog).split()[:1] and "shelfmarks" not in _count(dialog)
    assert dialog.through.box.isHidden()
    dialog.navigate_results(-1)
    assert _count(dialog) == "3 of 3 shelfmarks" and not dialog.through.box.isHidden()


def test_the_program_attaches_the_list_to_the_viewer_it_opens():
    """The call site: ``_show_result_dialog`` hands the viewer to what it goes through."""
    import inspect
    source = inspect.getsource(GenizahGUI._show_result_dialog)
    assert source.index("dlg.through = through") < source.index("through.attach(dlg)") < source.index("dlg.show()")


# -- the page it begins with --------------------------------------------------------------------

def _begins(tab):
    return tab._catalog_place.currentWidget() is tab._catalog_start


def test_it_begins_with_what_there_is_until_something_is_chosen(tab, asked):
    tab._catalog_start_async_refresh()
    _answer(asked, _rows(3), 1234)
    start = tab._catalog_start
    assert _begins(tab) and start.whole.text().strip() == "All 1,234 shelfmarks"
    letters = next(c for c in choices.SUBJECTS if c.label == "Letters")
    start.subjects[letters.sample].click()
    assert asked[-1]["domain"] == "Letters" and not _begins(tab)
    _answer(asked, _rows(3), 12)
    assert [text for text, _out in _chips(tab)] == ["Domain: Letters"]
    tab._catalog_clear_all_btn.click()
    assert _begins(tab) and start.whole.text().strip() == "All 1,234 shelfmarks"     # not the letters' 12
    start.whole.click()
    assert not _begins(tab) and asked[-1]["domain"] is None
    _answer(asked, _rows(3), 1234)
    assert not _begins(tab)
    _answer(asked, _rows(3), 1234)
    tab._catalog_next_btn.click()
    assert not _begins(tab)


def test_a_special_choice_is_a_filter_of_its_own(tab, asked):
    tab._catalog_pgp_filter = "has_pgp"
    feature = next(c for c in choices.FEATURES if c.value == "colophon")
    tab._catalog_start.features[feature.key].click()
    assert asked[-1]["criteria"] == feature.criteria and asked[-1]["pgp_filter"] == "all"
    tab._catalog_criteria["material"] = {"values": ["Paper"]}
    assert "material" not in feature.criteria                        # the page's own choice is not touched


def test_a_catalogue_that_cannot_be_read_says_so_in_place_of_the_page(tab, asked):
    tab._catalog_start_async_refresh()
    asked.answer({"data": {"error": "x"}})
    _turns()
    assert not _begins(tab) and tab._catalog_retry_btn.isVisible()
    tab._catalog_retry_btn.click()
    _answer(asked, _rows(1), 1)
    assert _begins(tab)


def test_the_subjects_say_the_trees_numbers_and_the_special_are_counted(tab, asked):
    tab._catalog_render_tree({"Documentary": {"count": 30, "children": [{"domain": "Letters", "count": 12562}]}}, 0)
    start = tab._catalog_start
    said = {c.label: start.subjects[c.sample].number for c in choices.SUBJECTS}
    assert said["Letters"] == "12,562" and said["Medicine"] == ""
    catalog_browse.lower_numbers(tab, {"Letters": 2})
    letters = next(c for c in choices.SUBJECTS if c.label == "Letters")
    assert start.subjects[letters.sample].number == "12,560"
    _until(lambda: start.counted)                                    # the small catalogue's own
    first, asked_for = start.features[choices.FEATURES[0].key].text(), []

    def results(limit, universe, **filters):
        asked_for.append(filters)
        return {"error": "x"} if len(asked_for) == 1 else {"total": 1000 + len(asked_for)}
    found = catalog_start.counts(SimpleNamespace(get_browse_results=results), None)
    assert asked_for == [c.filters() for c in choices.FEATURES] and len(found) == len(choices.FEATURES) - 1
    start._counted(0, found)
    names = [start.features[c.key].text() for c in choices.FEATURES]
    assert names[0] == first and names[1].endswith("1,002")


def test_the_subjects_pictures_are_there_at_once_and_with_no_network(tab, asked, monkeypatch):
    monkeypatch.setattr(shelf, "_load_image", lambda url: pytest.fail(f"fetched {url}"))
    monkeypatch.setattr(shelf, "_thumbnail_image", lambda sid, *_a, **_k: pytest.fail(f"fetched {sid}"))
    tiles = list(tab._catalog_start.subjects.values())
    seen = set()
    for tile in tiles:
        shown = tile.grab().toImage()
        colours = {shown.pixel(x, y) for x in range(4, tile.width() - 4, 9) for y in range(4, tile.high - 4, 9)}
        assert len(colours) > 20, tile.choice.label
        seen.add(tile._piece[0].cacheKey())
    assert len(seen) == len(tiles) == 12
    said = [label for label in tab._catalog_start.findChildren(QLabel) if label.text() == "Images: University of Pennsylvania Libraries"]
    assert len(said) == 1 and said[0].isVisible()                    # whose they are
    monkeypatch.setattr(choices, "PICTURES", Path("nowhere"))        # a file gone: the name and the number still stand
    tiles[0]._piece = None
    assert not tiles[0].grab().isNull() and tiles[0]._piece[0] is None


def _letters(start, points):
    font = QFont(start.font())
    font.setPointSizeF(points)
    start.setFont(font)
    _turns()
    return max(tile.sizeHint().width() for tile in start.subjects.values()) + start._grid.spacing()


def test_the_subjects_are_fewer_in_a_row_in_a_narrow_window(tab, asked):
    start = tab._catalog_start
    _letters(start, 4)                       # small enough for every name, whatever the letters here
    in_a_row = []
    for width in (1400, 900):
        tab.panel.resize(width, 760)
        _turns()
        tops = [tile.y() for tile in start.subjects.values()]
        in_a_row.append(tops.count(tops[0]))
        assert all(tile.geometry().right() <= start.viewport().width() for tile in start.subjects.values())
    assert in_a_row == [4, 3]


def test_with_large_letters_no_subjects_name_is_cut(tab, asked):
    start = tab._catalog_start
    tab.panel.resize(900, 760)
    _turns()
    assert _letters(start, 4) < start.viewport().width() / 3 and start._columns[0] == 3
    sizes = iter(range(5, 40))
    while _letters(start, next(sizes)) <= start.viewport().width() / 3:
        pass
    _turns()
    assert start._columns[0] == 2
    assert all(tile.width() >= tile.sizeHint().width() for tile in start.subjects.values())


# -- the last list ------------------------------------------------------------------------------

EVERYTHING = dict(_catalog_current_domain="Letters", _catalog_current_author="20", _catalog_text_all=["a b", "c"],
                  _catalog_text_phrases={"a b"}, _catalog_text_any=["d"], _catalog_text_not=["e"],
                  _catalog_library_filter=["CUL"], _catalog_library_mode="show_only", _catalog_pgp_filter="has_pgp",
                  _catalog_editions_filter="no_edition", _catalog_criteria={"material": {"values": ["Paper"]}})


def test_the_last_list_is_offered_and_comes_back_whole(tab, asked):
    for name, value in EVERYTHING.items():
        setattr(tab, name, copy.deepcopy(value))
    tab._catalog_list_again()
    _answer(asked, _rows(3), 3)
    wanted = {k: v for k, v in asked[-1].items() if not k.startswith("refresh")}
    tab._catalog_clear_all_btn.click()
    _answer(asked, _rows(3), 1234)
    start = tab._catalog_start
    start.hide()
    start.show()                                                     # as when the page is come back to
    _turns()
    assert start.back.isVisible() and start.back.toolTip() or "Letters" in start.back._label
    start.back.click()
    assert {k: v for k, v in asked[-1].items() if not k.startswith("refresh")} == wanted
    assert {name: getattr(tab, name) for name in EVERYTHING} == EVERYTHING


def test_a_list_of_nothing_is_not_kept(tab, asked):
    tab._catalog_text_all = ["zzz"]
    tab._catalog_list_again()
    _answer(asked, [], 0)
    assert catalog_start.last_list() is None


def test_no_recent_searches_means_no_last_list(tab, asked):
    tab._catalog_text_all = ["ketubba"]
    tab._catalog_list_again()
    _answer(asked, _rows(1), 1)
    assert catalog_start.last_list()["filters"] == {"text_all": ["ketubba"]}
    genizah_core.save_app_config({search_idle.SHOW_RECENT: False})
    assert catalog_start.last_list() is None                         # not offered
    tab._catalog_list_again()
    _answer(asked, _rows(1), 1)
    assert genizah_core.load_app_config().get(catalog_start.LAST_KEY) is None        # nor kept
    start = tab._catalog_start
    start._say_last()
    assert start.back.isHidden()


def test_another_languages_words_are_not_shown_on_the_way_back(tab, asked):
    tab._catalog_text_all = ["ketubba"]
    tab._catalog_list_again()
    _answer(asked, _rows(1), 1)
    start = tab._catalog_start
    start._say_last()
    assert "ketubba" in start.back._label
    genizah_core.save_app_config({catalog_start.LAST_KEY: {**catalog_start.last_list(), "lang": "he"}})
    start._say_last()
    assert "ketubba" not in start.back._label and not start.back.isHidden()


@pytest.mark.parametrize("kept", ("text", ["x"], {"filters": []}, {"filters": {}}, {"filters": {"text_all": []}}))
def test_a_last_list_that_is_none_is_not_offered(kept):
    genizah_core.save_app_config({catalog_start.LAST_KEY: kept})
    assert catalog_start.last_list() is None


# -- the shared pieces it leans on --------------------------------------------------------------

def test_a_widget_is_put_in_a_row_right_after_another():
    from desktop.widgets.overflow_row import OverflowRow
    row = OverflowRow()
    a, b, c = (row.add(QPushButton(name)) for name in "abc")
    new = row.add(QPushButton("new"), after=a)
    assert [row.row.itemAt(i).widget() for i in range(row.row.count())] == [a, new, b, c]


def test_a_picture_pool_has_its_own_catalogue(monkeypatch):
    monkeypatch.setattr(shelf, "catalogue", "the picker's", raising=False)
    monkeypatch.setattr(shelf, "_thumbnail_image", lambda sid, meta, width: (meta, width))
    came = []
    pool = shelf._ThumbPool(lambda sid, image, width=0: came.append((sid, image, width)), None,
                            width=lambda: 600, meta=lambda: "this page's")
    pool.want(["1"])
    _until(lambda: came)
    assert came == [("1", ("this page's", 600), 600)]
    _until(lambda: not pool.running())


def test_nothing_reads_the_pointer_where_there_is_no_manuscript(tab, asked):
    one = _listed(tab, asked, 1)
    index, part = one.lines.zone_at(QPoint(5, one.lines.viewport().height() - 3))
    assert not index.isValid() and part == "" and one.lines.tip(index, part) == ""
