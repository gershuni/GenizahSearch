# -*- coding: utf-8 -*-
"""The line spacing and the similar page of the desktop Joins Lab's results beside the reader's fragment
(desktop/joins_measures.py): on each result, in the table and in Compare, the sorts and the filter by them, what is
said over the results, and the reader's own measurement; and none of it while ``IMAGE_SCALE_ENABLED`` is off.

The real window and results' pane off the screen, the real reading of the measurements over a stand-in for the
catalogue's file. The words and the rule: tests/test_lab_measures.py, tests/test_line_spacing.py."""
from __future__ import annotations

import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel  # noqa: E402

from joins_lab_desktop import candidate, chips, english, make_lab, make_pane, opened, show, shown, sid  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

OWN, NEAR, FAR, MID, NONE = 1, 11, 12, 13, 14
NEAR_SAID, FAR_SAID = "Similar line spacing: 8.2 mm, yours 8.0", "Different line spacing: 14.0 mm, yours 8.0"
MID_SAID, NONE_SAID = "Line spacing: 10.0 mm, yours 8.0", "Line spacing not measured"
SAME_BOOK = "Similar page: perhaps the same book"
OWN_NOT = "Line spacing was not measured on your fragment."
UNREAD = "The catalogue data could not be read: the filters that need it are not applied."


def _pages(spacing, letters=3.0):
    """Two whole pages of 20 lines with that line spacing, as ``FjmsService.get_line_pages_batch`` gives them."""
    return [{"lines": 20, "written_height_cm": (spacing * 19 + letters) / 10, "letter_height_mm": letters,
             "written_width_cm": 10.0, "least_margin_cm": 1.5, "flagged": False}] * 2


class Catalogue:
    """The catalogue's file: *rows*, the measured pages by manuscript's number; None: they cannot be read."""

    def __init__(self, rows) -> None:
        self.rows, self.asked = rows, []

    def get_line_pages_batch(self, sys_ids):
        self.asked.append(list(sys_ids))
        return None if self.rows is None else {s: self.rows.get(int(s[2:]), []) for s in sys_ids}

    def get_measurement_summaries_batch(self, _sys_ids):
        return {}

    def get_domains_for_sys_ids(self, _sys_ids):
        return {}

    def get_domain_hierarchy(self):
        return {}


MEASURED = {OWN: _pages(8.0), NEAR: _pages(8.2), FAR: _pages(14.0, letters=5.0), MID: _pages(10.0, letters=4.0)}
NOT_MINE = {n: rows for n, rows in MEASURED.items() if n != OWN}


@pytest.fixture(autouse=True)
def on(monkeypatch):
    english(monkeypatch)
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    monkeypatch.setattr("shared.lab_measures._lines_and_photos", lambda: None)      # FGP's measurements alone


@pytest.fixture
def open_lab(monkeypatch):
    """open_lab(rows): the lab on fragment 1, its results the four others, their measurements read from *rows*."""
    from desktop.joins_workers import EnrichWorker
    made = []

    def make(rows=None, results=(FAR, NONE, MID, NEAR), read=True):
        lab = make_lab(monkeypatch)
        made.append(lab)
        lab.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
        lab.catalogue = Catalogue(rows)
        monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda *_a, **_k: lab.catalogue)

        def read_now(*args, **kwargs):
            worker = EnrichWorker(*args, **kwargs)
            worker.start = worker.run               # on this thread
            lab.workers.append(worker)
            return worker
        lab.workers = []
        monkeypatch.setattr("desktop.joins_pane.EnrichWorker", read_now)
        lab.set_anchor(opened(OWN))
        lab.show()
        if read:
            search(lab, results)
        return lab
    yield make
    for lab in made:
        lab.close()


def search(lab, results):
    """The results of a search of the texts come."""
    from desktop.joins_pane import Run
    pane = lab.pane
    pane._runs["text"] = Run(SimpleNamespace(way="text", hits=(), query="", sentence="", other=None),
                             cands=[candidate(n) for n in results])
    pane.find.way = pane._shown_way = "text"
    pane.find.fold()
    pane._assemble()
    pane.view.draw_all()


def marks(pane):
    """What each result on show says of its writing."""
    return {int(card.sid[2:]): said(card.signs) for card in pane.cards.values()}


def said(widget):
    """The words of the labels in sight in *widget*."""
    return words(widget) if not widget.isHidden() else []


def words(widget):
    texts = [getattr(label, "full_text", label.text()) for label in widget.findChildren(QLabel) if not label.isHidden()]
    return [text.replace("\u00a0", " ") for text in texts if text.strip("\u00a0 ")]


def sort_by(pane, order):
    at = pane.view.order.findData(order)
    pane.view.order.setCurrentIndex(at)
    pane.view.order.activated.emit(at)
    pane.view.draw_all()


def hide_different(pane, on=True):
    """The filter's box pressed."""
    box = pane.view.spacing
    assert box.isVisible() and box.isEnabled() and box.isChecked() is not on
    box.click()
    pane.view.draw_all()


def hidden_from_before(pane):
    """The filter on where its box cannot be ticked: in a session that was kept."""
    pane.measures.hide_different = True
    pane.filters_changed()
    pane.view.draw_all()


# -- on each result -------------------------------------------------------------------------------------------

@pytest.mark.parametrize("view", ["rows", "pictures"])
def test_each_result_says_how_its_lines_stand_to_the_fragments(open_lab, view):
    lab = open_lab(MEASURED, read=False)
    lab.pane.view_mode = view
    search(lab, (FAR, NONE, MID, NEAR))
    assert marks(lab.pane) == {FAR: [FAR_SAID], NONE: [NONE_SAID], MID: [MID_SAID], NEAR: [NEAR_SAID, SAME_BOOK]}
    card = next(card for card in lab.pane.cards.values() if card.sid == sid(NEAR))
    assert card.isAncestorOf(card.signs) and not card.signs.isHidden() and card.signs.height() > 0
    assert lab.pane.view.measured.isHidden()                                # nothing to say over the results


def test_the_icon_has_the_colour_of_what_is_said_and_the_note_says_how_much_is_known(open_lab):
    from desktop import theme
    from desktop.widgets.icons import IconLabel
    lab = open_lab(MEASURED)
    colours = {int(card.sid[2:]): [i._colour for i in card.signs.findChildren(IconLabel)] for card in lab.pane.cards.values()}
    assert colours == {FAR: [theme.ICON_AMBER], NONE: [None], MID: [None], NEAR: [theme.ICON_GREEN] * 2}
    holder = lab.pane.cards[0].signs.findChildren(IconLabel)[0].parentWidget()
    assert "about a third of the Genizah fragments" in holder.toolTip() and holder.toolTip().startswith("<p")


def test_the_table_has_the_websites_two_columns_after_the_size(open_lab):
    lab = open_lab(MEASURED)
    lab.pane.set_view("table")
    table = lab.pane.view.table
    head = table.horizontalHeader()
    in_order = [table.horizontalHeaderItem(head.logicalIndex(at)).text() for at in range(table.columnCount())]
    assert in_order[-5:] == ["Size", "Line spacing", "Same book?", "Page", "Your marks"]
    rows = {table.item(at, table.SHELF).text(): [table.item(at, c).text().replace("\u00a0", " ") for c in (table.SPACING, table.BOOK)]
            for at in range(table.rowCount())}
    assert rows == {"T-S 11": ["Similar: 8.2 mm, yours 8.0", "Similar page"], "T-S 12": ["Different: 14.0 mm, yours 8.0", "—"],
                    "T-S 13": ["10.0 mm, yours 8.0", "—"], "T-S 14": ["—", "—"]}


@pytest.mark.parametrize("offset", [0, 4])
def test_the_tables_measurements_are_never_cut(open_lab, offset):
    lab = open_lab(MEASURED)
    lab.resize(1000, 700)
    font = lab.font()
    font.setPointSizeF(font.pointSizeF() + offset)
    lab.pane.view.table.setFont(font)
    lab.pane.set_view("table")
    QApplication.processEvents()
    table = lab.pane.view.table
    metrics = table.fontMetrics()
    widest = max(metrics.horizontalAdvance(part) for part in table.item(0, table.SPACING).text().rsplit(" ", 1))
    assert table.columnWidth(table.SPACING) >= widest + 6
    assert table.rowHeight(0) >= 2 * metrics.lineSpacing()


# -- the sorts and the filter ---------------------------------------------------------------------------------

def test_the_results_are_sorted_by_line_spacing_and_by_similar_page(open_lab):
    lab = open_lab(MEASURED)
    order = lab.pane.view.order
    assert [order.itemText(at) for at in range(order.count())] == ["Rank", "Library", "Domain", "Line spacing", "Similar page"]
    sort_by(lab.pane, "spacing")
    assert shown(lab.pane) == [NEAR, MID, NONE, FAR]
    [note] = lab.pane.view.measured.said()
    assert note.startswith("Line spacing is the distance from one line")
    sort_by(lab.pane, "book")
    assert shown(lab.pane) == [NEAR, FAR, NONE, MID]                        # the others as they stood
    [note] = lab.pane.view.measured.said()
    assert note.startswith("Similar pages are looked for only among")
    sort_by(lab.pane, "rank")
    assert shown(lab.pane) == [FAR, NONE, MID, NEAR] and lab.pane.view.measured.isHidden()


def test_the_filter_hides_only_a_different_line_spacing_and_says_how_many(open_lab):
    lab = open_lab(MEASURED, results=(FAR, FAR, NONE, MID, NEAR))
    box, view = lab.pane.view.spacing, lab.pane.view
    hidden = len(lab.pane.results) - 3
    assert hidden >= 1 and box.text() == f"Hide a different line spacing ({hidden})"            # before it is ticked
    assert "Hide fragments with a different line spacing. Fragments that were not measured stay." in box.toolTip()
    hide_different(lab.pane)
    assert shown(lab.pane) == [NONE, MID, NEAR] and box.text().endswith(f"({hidden})")
    assert view.measured.said()[-1] == f"Hidden for a different line spacing: {hidden}"
    assert not view.measured.rest.isHidden() and view.measured.isVisible()
    assert "(" not in view.more.text() and not chips(lab.pane)           # the tick itself is in sight
    hide_different(lab.pane, on=False)
    assert FAR in shown(lab.pane) and view.measured.isHidden()


def test_the_filters_box_stands_beside_the_look_alikes_and_not_in_the_window(open_lab, monkeypatch):
    from desktop.joins_filters import MoreFilters
    lab = open_lab(MEASURED)
    view, seen = lab.pane.view, []
    assert view.filters.isAncestorOf(view.spacing) and view.filters.isAncestorOf(view.alike)
    monkeypatch.setattr(MoreFilters, "exec", lambda window: seen.extend(words(window)) or window.apply_button.click())
    hide_different(lab.pane)
    view.more.click()
    assert seen and not any("line spacing" in text for text in seen)
    assert view.spacing.isChecked() and FAR not in shown(lab.pane)       # Apply there leaves it as it is


def test_the_hidden_ones_are_counted_among_those_the_other_filters_keep(open_lab):
    lab = open_lab(MEASURED)
    hide_different(lab.pane)
    lab.pane.filter_in.setText("T-S 11")
    lab.pane.filters_changed()
    box = lab.pane.view.spacing
    assert shown(lab.pane) == [NEAR] and box.text().endswith("(0)")
    assert lab.pane.view.measured.said()[-1] == "Hidden for a different line spacing: 0"
    hide_different(lab.pane, on=False)                                   # with none it can always be unticked
    assert not box.isEnabled() and box.text().endswith("(0)")


def test_clearing_the_filters_shows_all_and_keeps_the_readers_measurement(open_lab, monkeypatch):
    lab = open_lab(NOT_MINE)
    lab.take_line_spacing(8.0)
    hide_different(lab.pane)
    assert FAR not in shown(lab.pane)
    lab.pane._clear_filters()
    assert FAR in shown(lab.pane) and lab.pane.measures.by_hand == 8.0


# -- what is not known ----------------------------------------------------------------------------------------

def test_a_fragment_that_was_not_measured_says_so_once(open_lab, monkeypatch):
    lab = open_lab(NOT_MINE)
    note = lab.pane.view.measured
    assert set(map(tuple, marks(lab.pane).values())) == {()}
    assert note.said() == [OWN_NOT] and note.isVisible()
    assert not note.measure.isHidden() and note.forget.isHidden()
    box = lab.pane.view.spacing
    assert not box.isEnabled() and OWN_NOT in box.toolTip() and "(" not in box.text()
    hidden_from_before(lab.pane)
    assert box.isEnabled() and box.isChecked()
    assert shown(lab.pane) == [FAR, NONE, MID, NEAR] and note.said() == [OWN_NOT]
    sort_by(lab.pane, "book")
    assert note.said() == [OWN_NOT, "No whole page of your fragment was measured: there is no similar page to sort by."]


def test_a_catalogue_that_cannot_be_read_is_not_a_fragment_that_was_not_measured(open_lab, monkeypatch):
    lab = open_lab(None)
    assert lab.pane.view.measured.isHidden() and set(map(tuple, marks(lab.pane).values())) == {()}
    sort_by(lab.pane, "spacing")
    assert shown(lab.pane) == [FAR, NONE, MID, NEAR] and lab.pane.view.measured.said() == [UNREAD]
    sort_by(lab.pane, "rank")
    hidden_from_before(lab.pane)
    assert len(shown(lab.pane)) == 4 and lab.pane.view.measured.said() == [UNREAD]
    lab.catalogue.rows = MEASURED                                           # the next search asks again
    search(lab, (FAR, NEAR))
    assert shown(lab.pane) == [NEAR]


def test_nothing_is_said_of_a_catalogue_while_it_is_being_read(monkeypatch):
    pane = make_pane(monkeypatch, catalogue=True)
    monkeypatch.setattr("shared.fjms_service.get_fjms_service", lambda *_a, **_k: MagicMock())
    pane.view.order.setCurrentIndex(pane.view.order.findData("spacing"))
    show(pane, [candidate(FAR)])
    pane._start_enrich()
    pane.filters_changed()
    assert pane.view.measured.isHidden()
    pane.made["EnrichWorker"][-1].enriched.emit({})
    assert pane.view.measured.said() == [UNREAD]


# -- what is computed comes later -----------------------------------------------------------------------------

@pytest.fixture
def in_two_goes(open_lab, monkeypatch):
    """The lab whose second go, what is computed, is held back; ``lab.compute()`` brings it."""
    monkeypatch.setattr("shared.lab_measures._lines_and_photos", lambda: ("lines", "nli"))
    monkeypatch.setattr("shared.lab_measures._computed", lambda sys_id, *_: ((8.1,), (8.3,)) if sys_id == sid(NONE) else ())
    from desktop.joins_workers import EnrichWorker
    held = []
    first = EnrichWorker._tell

    def tell(worker, writing):
        if writing is not None and sid(NONE) in writing:
            held.append(lambda: first(worker, writing))
        else:
            first(worker, writing)
    monkeypatch.setattr(EnrichWorker, "_tell", tell)

    def make(view="rows", order=None):
        lab = open_lab(MEASURED, read=False)
        lab.resize(1300, 800)
        lab.pane.view_mode = view
        if order:
            sort_by(lab.pane, order)
        search(lab, (FAR, NONE, MID, NEAR))
        lab.compute = lambda: held.pop()()
        assert len(held) == 1
        return lab
    return make


def test_the_worker_tells_what_is_measured_then_the_results_then_what_is_computed(monkeypatch):
    from desktop.joins_workers import EnrichWorker
    monkeypatch.setattr("shared.lab_measures._lines_and_photos", lambda: ("lines", "nli"))
    computing = []
    monkeypatch.setattr("shared.lab_measures._computed", lambda sys_id, *_: computing.append(sys_id) or ((8.1,), (8.3,)))

    def told(stop_at=None, rows=MEASURED):
        worker = EnrichWorker(Catalogue(rows), [candidate(NONE)], writing_of=[sid(OWN), sid(FAR), sid(NONE), sid(15)])
        said = []
        worker.measured.connect(lambda writing: said.append(sorted(int(s[2:]) for s, w in writing.items() if w.spacings)))
        worker.enriched.connect(lambda known: said.append("results"))
        worker.enriched.connect(lambda _known: stop_at == "results" and worker.cancel())
        computing.clear()
        if stop_at == "last":
            monkeypatch.setattr("shared.lab_measures._computed", lambda sys_id, *_: sys_id == sid(15) and worker.cancel() or ())
        if stop_at == "exit":
            monkeypatch.setattr(worker, "isInterruptionRequested", lambda: len(computing) == 1, raising=False)
        worker.run()
        return said
    assert told() == [[OWN, FAR], "results", [NONE, 15]] and computing == [sid(NONE), sid(15)]
    assert told("results") == [[OWN, FAR], "results"] and computing == []
    assert told("exit") == [[OWN, FAR], "results"] and computing == [sid(NONE)]
    assert told(rows=None) == ["results"]
    assert told("last") == [[OWN, FAR], "results"]


def test_another_fragment_stops_the_computing_of_the_last_ones(in_two_goes, monkeypatch):
    from desktop.gui_threads import _retire_worker
    from shared.lab_measures import Writing
    lab = in_two_goes()
    monkeypatch.setattr("desktop.joins_pane._retire_worker", _retire_worker)      # the real one, not the stand-ins'
    worker = lab.workers[-1]
    lab.set_anchor(opened(NEAR))
    assert worker._cancel
    worker.measured.emit({sid(NONE): Writing((8.1,))})                      # late: told to nobody
    assert lab.pane.measures.unread([sid(NONE)]) == [sid(NEAR), sid(NONE)]


@pytest.mark.parametrize("view", ["rows", "pictures"])
def test_a_computed_spacing_is_written_on_the_result_that_stays_in_its_place(in_two_goes, view):
    lab = in_two_goes(view)
    pane = lab.pane
    pane.set_card_size("xl")                                                # room for the words on one line
    pane.view.draw_all()
    QApplication.processEvents()
    cards = dict(pane.cards)
    card = next(card for card in cards.values() if card.sid == sid(NONE))
    assert marks(pane)[NONE] == ["Line spacing: …"] and marks(pane)[FAR] == [FAR_SAID]      # not yet "not measured"
    before = card.height(), card.compare_btn.mapTo(card, card.compare_btn.rect().topLeft())
    lab.compute()                                                           # settled at once, with no events between
    assert marks(pane)[NONE] == ["Similar line spacing: 8.1 mm, yours 8.0"]
    assert pane.cards == cards                                              # not drawn again: the reader is at them
    assert (card.height(), card.compare_btn.mapTo(card, card.compare_btn.rect().topLeft())) == before


def test_a_computed_spacing_is_written_in_the_table_and_in_compare(in_two_goes):
    lab = in_two_goes("table")
    table = lab.pane.view.table
    ticked = table.item(1, table.TICK)
    lab.pane.open_compare(1)
    compare = lab.pane._compare
    assert table.item(1, table.SPACING).text() == "—" and said(compare.signs) == ["Line spacing: …"]
    lab.compute()
    assert table.item(1, table.SPACING).text().replace("\u00a0", " ") == "Similar: 8.1 mm, yours 8.0"
    assert said(compare.signs) == ["Similar line spacing: 8.1 mm, yours 8.0"]
    assert table.item(1, table.TICK) is ticked and lab.pane._selected_keys == set()


def test_the_sort_by_line_spacing_takes_the_computed_ones_in(in_two_goes):
    lab = in_two_goes(order="spacing")
    assert shown(lab.pane) == [NEAR, MID, NONE, FAR]
    lab.compute()
    assert shown(lab.pane) == [NONE, NEAR, MID, FAR]


# -- Compare --------------------------------------------------------------------------------------------------

def test_compare_says_it_of_the_result_on_show(open_lab):
    lab = open_lab(MEASURED)
    lab.pane.open_compare(2)
    compare = lab.pane._compare
    assert said(compare.signs) == [MID_SAID]
    QTest.mouseClick(compare.nxt_btn, Qt.MouseButton.LeftButton)
    assert compare.current().sys_id == sid(NEAR) and said(compare.signs) == [NEAR_SAID, SAME_BOOK]
    for expected in (MID_SAID, NONE_SAID, FAR_SAID):
        compare.step(-1)
        assert said(compare.signs) == [expected]


def test_compare_follows_the_readers_measurement(open_lab):
    lab = open_lab(NOT_MINE)
    lab.pane.open_compare(0)
    compare = lab.pane._compare
    assert said(compare.signs) == [OWN_NOT]
    lab.take_line_spacing(7.0)
    assert said(compare.signs) == ["Different line spacing: 14.0 mm, yours 7.0"]
    lab.pane.view.measured.forget.click()
    assert said(compare.signs) == [OWN_NOT]


# -- the reader's own measurement -----------------------------------------------------------------------------

def test_the_reader_measures_the_fragment(open_lab, monkeypatch):
    lab = open_lab(NOT_MINE, results=tuple(range(20, 45)) + (FAR, NEAR, MID))
    hidden_from_before(lab.pane)
    lab.pane._page = 1
    lab.pane.render_results()
    assert lab.take_line_spacing(7.0, sid(OWN)) is True
    note = lab.pane.view.measured
    assert note.said()[0] == "Your fragment's line spacing: 7.0 mm, measured by you."
    assert note.said()[-1] == "Hidden for a different line spacing: 1" and FAR not in shown(lab.pane)
    assert lab.pane._page == 0                                              # from the first page again
    # 10.0 mm is 43% from it: "different" beside a measurement of FGP's, no verdict beside this one.
    assert MID in shown(lab.pane) and lab.pane.match_of(sid(MID)).verdict == "between"
    assert not note.forget.isHidden()
    note.forget.click()
    assert note.said() == [OWN_NOT] and FAR in shown(lab.pane) and note.forget.isHidden()


def test_only_a_line_spacing_of_the_fragment_on_show_is_taken(open_lab):
    lab = open_lab(NOT_MINE)
    for mm in (0, 1, 40, -5, None, "8", float("nan")):
        assert lab.take_line_spacing(mm) is False
    assert lab.take_line_spacing(8.0, sid(2)) is False                      # the fragment measured is not on show
    assert lab.pane.view.measured.said() == [OWN_NOT]


def test_fgps_own_measurement_comes_first(open_lab):
    lab = open_lab(MEASURED)
    lab.take_line_spacing(20.0)
    assert marks(lab.pane)[NEAR] == [NEAR_SAID, SAME_BOOK] and lab.pane.view.measured.isHidden()


def test_the_button_is_there_where_the_lab_has_a_tool_and_opens_it_on_the_image(open_lab):
    """The tool itself: test_desktop_measure_spacing.py."""
    from desktop.joins_fragment_panel import IMAGE, KNOWN
    lab = open_lab(NOT_MINE)
    assert lab.measure_tool is not None and not lab.pane.view.measured.measure.isHidden()
    lab.measure_tool = None
    lab.pane.filters_changed()
    assert lab.pane.view.measured.measure.isHidden()
    used = []
    lab.measure_tool = lambda: used.append(lab._panel.stack.currentIndex())
    lab._panel.show_tab(KNOWN)
    lab.pane.filters_changed()
    note = lab.pane.view.measured
    assert not note.measure.isHidden() and note.measure.text() == "Measure it on the image" == note.measure.accessibleName()
    note.measure.setFocus()
    QTest.keyClick(note.measure, Qt.Key.Key_Space)
    assert used == [IMAGE]
    lab.take_line_spacing(8.0)
    assert note.measure.text() == "Measure again" == note.measure.toolTip()
    QTest.mouseClick(note.measure, Qt.MouseButton.LeftButton)
    assert used == [IMAGE, IMAGE]


def test_the_session_brings_back_the_measurement_the_filter_and_the_sort(open_lab, monkeypatch):
    lab = open_lab(NOT_MINE)
    lab.take_line_spacing(7.0)
    hide_different(lab.pane)
    sort_by(lab.pane, "spacing")
    state = lab.to_state()
    assert state["own_spacing"] == [sid(OWN), 7.0] and state["hide_spacing"] is True and state["order"] == "spacing"
    again = open_lab(NOT_MINE, read=False)
    again.restore_state(state)
    search(again, (FAR, NONE, MID, NEAR))
    assert shown(again.pane) == [NEAR, MID, NONE]
    assert again.pane.view.measured.said()[0] == "Your fragment's line spacing: 7.0 mm, measured by you."
    assert again.to_state()["own_spacing"] == [sid(OWN), 7.0]


def test_another_fragment_is_asked_of_anew_and_the_measurement_waits_for_its_own(open_lab):
    lab = open_lab(NOT_MINE)
    lab.take_line_spacing(8.0)
    lab.set_anchor(opened(NEAR))
    search(lab, (FAR, MID))
    assert lab.catalogue.asked[-1] == [sid(NEAR), sid(FAR), sid(MID)]
    assert marks(lab.pane)[FAR] == ["Different line spacing: 14.0 mm, yours 8.2"]
    lab.set_anchor(opened(OWN))
    search(lab, (FAR, MID))
    assert marks(lab.pane)[FAR] == [FAR_SAID]


# -- off, light and dark --------------------------------------------------------------------------------------

def test_off_there_is_nothing_of_it_and_nothing_is_read(open_lab, monkeypatch):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "0")
    lab = open_lab(MEASURED)
    pane = lab.pane
    assert lab.catalogue.asked == [] and pane.measures is None and pane.view.measured is None
    assert set(map(tuple, marks(pane).values())) == {()}
    assert [pane.view.order.itemData(at) for at in range(pane.view.order.count())] == ["rank", "library", "domain"]
    assert pane.view.table.columnCount() == 9
    assert pane.view.spacing is None
    pane.open_compare(0)
    assert pane._compare.signs.isHidden()
    assert lab.take_line_spacing(8.0) is False
    state = lab.to_state()
    assert "own_spacing" not in state and "hide_spacing" not in state
    lab.restore_state({**state, "order": "spacing", "hide_spacing": True, "own_spacing": [sid(OWN), 8.0]})
    assert lab.to_state()["order"] == "rank"


def test_the_words_follow_light_and_dark(open_lab):
    from PyQt6.QtGui import QColor, QPalette

    from desktop import theme
    lab = open_lab(NOT_MINE)
    rest = lab.pane.view.measured.rest
    was = QPalette(QApplication.palette())
    try:
        for dark, window in ((True, "#1e1e1e"), (False, "#f0f0f0")):
            palette = QPalette(was)
            for role in (QPalette.ColorRole.Window, QPalette.ColorRole.Base):
                palette.setColor(role, QColor(window))
            QApplication.setPalette(palette)
            QApplication.processEvents()
            assert rest.palette().color(QPalette.ColorRole.WindowText).name() == theme.shades(dark).muted_text.lower()
    finally:
        QApplication.setPalette(was)
