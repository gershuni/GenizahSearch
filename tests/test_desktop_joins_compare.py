# -*- coding: utf-8 -*-
"""The desktop Joins Lab's Compare (desktop/joins_compare.py): a result beside the fragment, what is said of each, and
that every press does what the lab's own button does."""
from __future__ import annotations

import sys

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QWidget  # noqa: E402

from joins_lab_desktop import (  # noqa: E402
    ANCHOR, candidate, english, make_lab, make_pane, opened, show, shown, sid, stub_readers,
)

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


@pytest.fixture
def made(monkeypatch):
    english(monkeypatch)
    return stub_readers(monkeypatch)


@pytest.fixture
def pane(monkeypatch, made):
    """The results pane, its window a real widget: Compare is that window's."""
    out = make_pane(monkeypatch)
    window = QWidget()
    for name, value in vars(out.wb).items():
        setattr(window, name, value)
    window._candidate_pane, window.pane, out.wb = out, out, window
    window.anchor_library_and_title = lambda: ("CUL", "הגדה של פסח")
    window.anchor_page, window.anchor_volume = lambda: 2, lambda: ""
    window.done = []
    for name in ("open_result_in_browse", "open_result_in_puzzle", "open_result_as_join", "work_from"):
        setattr(window, name, lambda c, name=name: window.done.append((name, c.sys_id)))
    window._anchor_browse = lambda: window.done.append("own browse")

    def mark(sys_id, value):
        window.triage[sys_id] = value if window.triage.get(sys_id) != value else None
        out.marked(sys_id)
    window.mark = mark
    show(out, [candidate(n, page=n, text=f"אמר רבי {n}", highlight_pattern="רבי") for n in (1, 2, 3)])
    yield out
    out.close_compare()


def _open(pane, at=0):
    pane.open_compare(at)
    return pane._compare


def test_both_are_opened_at_their_pages(pane, made):
    window = _open(pane, 1)
    assert [(r.args[2], r.args[3]) for r in made["PageReader"]] == [(ANCHOR, 2), (sid(2), 2)]
    assert (window.anchor.card.shelfmark(), window.found.card.shelfmark()) == ("T-S NS 157.175", "T-S 2")
    assert window.anchor.card.said.full_text == "Your fragment" and "הגדה של פסח" in window.anchor.card.what.full_text
    assert window.where.text() == "2 of 3"


def test_a_result_of_a_later_volume_is_shown_from_that_volume(pane, made, monkeypatch):
    from dataclasses import replace

    from desktop import joins_workers
    monkeypatch.setattr(joins_workers, "get_volumes_for_sys_id", lambda s: ["two", "of them"] if s == sid(1) else [])
    pane.wb.filtered = [replace(pane.results[0], uid="IE2_P000001_FL21"), *pane.results[1:]]
    window = _open(pane)
    assert made["PageReader"][-1].args[-1] == "IE2" == window.found.pages.volume
    assert "volume_ie=IE2" in window.found._link_buttons[-1].toolTip()
    window.nxt_btn.click()
    assert made["PageReader"][-1].args[-1] == "" == window.found.pages.volume


def test_the_words_found_are_marked_on_the_result_alone(pane, made):
    window = _open(pane)
    for reader in made["PageReader"]:
        reader.text_ready.emit({"text": "אמר רבי עקיבא", "total_pages": 3})
    assert "background-color" in window.found.pages.browser.toHtml()
    assert "background-color" not in window.anchor.pages.browser.toHtml()


def test_the_results_turn_and_stop_at_both_ends(pane):
    window = _open(pane)
    assert not window.prev_btn.isEnabled()
    window.nxt_btn.click()
    window.nxt_btn.click()
    assert window.where.text() == "3 of 3" and not window.nxt_btn.isEnabled()
    window.step(1)
    assert window.current().sys_id == sid(3)


def test_filters_changed_meanwhile_do_not_move_it(pane):
    """It goes on through the results it was opened with: a press never lands on another."""
    window = _open(pane, 2)
    pane.filter_in.setText("T-S 1")
    pane.filters_changed()
    assert shown(pane) == [1]
    window.join.click()
    window.prev_btn.click()
    window.puzzle.click()
    assert pane.wb.done == [("open_result_as_join", sid(3)), ("open_result_in_puzzle", sid(2))]


def test_a_mark_is_the_labs_and_a_second_press_takes_it_off(pane):
    window = _open(pane)
    window.marks.buttons["maybe"].click()
    assert pane.wb.triage[sid(1)] == "maybe" and pane.cards[0].marks.buttons["maybe"].isChecked()
    window.marks.buttons["maybe"].click()
    assert not pane.wb.triage[sid(1)] and not window.marks.buttons["maybe"].isChecked()
    pane.cards[0].marks.buttons["yes"].click()                      # and one made in the list shows here
    assert window.marks.buttons["yes"].isChecked()
    window.nxt_btn.click()
    assert not window.marks.buttons["yes"].isChecked()


def test_what_is_known_of_each_comes_and_a_late_answer_is_dropped(pane, made):
    window = _open(pane)
    _own, first = made["DetailsReader"]
    late = first.done.slots[0]
    late(sid(1), 1, {"dating": "1100", "links": [{"label": "Ktiv", "url": "https://ktiv.example/?a=1&b=2"}]})
    assert "1100" in window.found.card.what.full_text
    buttons = window.found._link_buttons
    assert [button.text() for button in buttons] == ["Ktiv", "Website"]
    assert sid(1) in buttons[1].toolTip() and "page=1" in buttons[1].toolTip()
    window.nxt_btn.click()
    late(sid(1), 1, {"dating": "STALE"})
    assert "STALE" not in window.found.card.what.full_text
    assert [button.text() for button in window.found._link_buttons] == ["Website"]


def test_the_page_turned_to_has_its_own_details(pane, made):
    """The page picks the Princeton document."""
    window = _open(pane)
    assert "page=1" in window.found._link_buttons[-1].toolTip()     # our own link does not wait for them
    made["PageReader"][1].text_ready.emit({"text": "", "total_pages": 4})
    window.found.pages.next.click()
    assert made["DetailsReader"][-1].args[1:] == (sid(1), 2)
    assert "page=2" in window.found._link_buttons[-1].toolTip()
    window.nxt_btn.click()
    assert sid(2) in window.found._link_buttons[-1].toolTip()       # and never the result before it


def test_the_arrows_turn_by_the_direction_of_reading(pane, made, monkeypatch):
    for lang, forward in (("en", Qt.Key.Key_Right), ("he", Qt.Key.Key_Left)):
        english(monkeypatch, lang)
        window = _open(pane)
        window.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
        window.show()
        window.activateWindow()
        QApplication.processEvents()
        from PyQt6.QtGui import QShortcut
        [turn] = [s for s in window.findChildren(QShortcut) if s.key().toString() == ("Right" if forward == Qt.Key.Key_Right else "Left")]
        turn.activated.emit()
        assert window.idx == 1, lang


def test_enter_presses_nothing_and_escape_closes(pane, made):
    window = _open(pane)
    QTest.keyClick(window, Qt.Key.Key_Return)
    assert pane.wb.done == [] and pane._compare is window
    readers = made["PageReader"][-2:]
    QTest.keyClick(window, Qt.Key.Key_Escape)
    assert all(reader.cancelled for reader in readers)              # nothing goes on being read for it


def test_one_opened_in_anothers_place_stays_open(pane):
    """The first one's going away does not forget the second."""
    first = _open(pane, 0)
    second = _open(pane, 1)
    pane._compare_gone(id(first))
    assert pane._compare is second
    pane._compare_gone(id(second))
    assert pane._compare is None


def test_it_closes_with_the_fragment_it_compares_to(pane):
    window = _open(pane)
    window.found.card.actions.findChildren(type(window.join))[-1].click()       # "Work from it"
    assert pane.wb.done == [("work_from", sid(1))]
    window = _open(pane)
    pane.forget_fragment()
    assert pane._compare is None


def test_a_fit_is_said_of_a_result_of_the_tear(pane):
    pane._runs["text"].fits = {pane.results[0].key: {"places": 2, "of": 3, "lines": []}}
    assert _open(pane).found.card.said.full_text == "2 of 3 places"


def test_why_a_result_is_there_is_said_beside_it(pane):
    from dataclasses import replace
    beside, alike = replace(pane.results[0], via_other_side=True), replace(pane.results[1], via_vs=True)
    pane.wb.filtered = [beside, alike, *pane.results[2:]]
    pane._runs["text"].fits = {alike.key: {"places": 2, "of": 3, "lines": []}}
    window = _open(pane)
    assert window.found.card.said.full_text == "other side"
    window.nxt_btn.click()
    assert window.found.card.said.full_text == "visual similarity · 2 of 3 places"


def test_the_material_of_both_is_said_with_their_size(pane, made, monkeypatch):
    window = _open(pane)
    details = {"width_cm": 13.2, "height_cm": 18.4, "material": "Parchment"}
    window.found._details_came(sid(1), 1, details)
    assert "Parchment" in window.found.card.what.full_text
    english(monkeypatch, "he")
    window.found._details_came(sid(1), 1, details)
    assert "קלף" in window.found.card.what.full_text


def test_nothing_opens_without_a_fragment_or_past_the_results(pane):
    pane.open_compare(17)
    pane.wb._anchor_sid = None
    pane.open_compare(0)
    assert pane._compare is None


def test_what_compare_needs_is_what_the_window_has():
    """The stand-in window above has the names of the real one."""
    from desktop.join_workbench import JoinWorkbenchWindow
    for name in ("anchor_library_and_title", "anchor_page", "anchor_volume", "anchor_shelfmark", "open_result_in_browse", "open_result_in_puzzle",
                 "open_result_as_join", "open_result_in_list", "work_from", "_anchor_browse", "mark", "_cancel_images",
                 "read_other_page", "form_opened"):
        assert callable(getattr(JoinWorkbenchWindow, name)), name


@pytest.mark.parametrize("lang", ["en", "he"])
def test_the_two_sides_are_halves_and_a_card_shows_all_its_links(monkeypatch, lang):
    """A card whose links take a second line was drawn one line high, lower than the other's, its last link cut."""
    english(monkeypatch, lang)
    lab = make_lab(monkeypatch)
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(2)])
    lab.pane.open_compare(0)
    window = lab.pane._compare
    if window.fontMetrics().averageCharWidth() >= 10:
        pytest.skip("the offscreen platform has no font here, only wide boxes: nothing fits as it does on a screen")
    window.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    window.show()
    links = [{"label": label, "url": f"https://h.invalid/{n}"} for n, label in enumerate(("Ktiv", "Cambridge Digital Library", "PGP"))]
    for width, one_line in ((1280, True), (720, False)):   # how many at 720 is the font's to say
        window.resize(width, 800)
        for side, count in ((window.anchor, 3), (window.found, 1)):
            side._details_came(side.pages.sys_id, side.pages.page, {"links": links[:count]})
        for _ in range(8):
            QApplication.processEvents()
        assert abs(window.anchor.width() - window.found.width()) <= 1, width
        assert window.anchor.card.y() == window.found.card.y() == 0, width
        assert (len({button.y() for button in window.anchor._link_buttons}) == 1) == one_line, width
        for side in (window.anchor, window.found):
            for button in side._link_buttons:
                assert side.card.rect().contains(button.rect().translated(button.mapTo(side.card, button.rect().topLeft()))), width
    window.close()
