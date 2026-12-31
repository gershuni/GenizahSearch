# -*- coding: utf-8 -*-
"""The desktop Joins Lab's window (desktop/join_workbench.py): opening a fragment, going from one to another, what is
done with a result in the rest of the program, and what a kept session brings back.

The real window on a stand-in program, off the screen; its workers are stand-ins (joins_lab_desktop.py).
"""
from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QInputDialog, QLabel, QMessageBox, QPushButton, QToolButton  # noqa: E402

from joins_lab_desktop import candidate, english, make_lab, opened, result_row, show, sid  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


@pytest.fixture(autouse=True)
def in_english(monkeypatch):
    english(monkeypatch)


@pytest.fixture
def lab(monkeypatch):
    out = make_lab(monkeypatch)
    out.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    yield out
    out.close()


def _text(lab, text, pages=3):
    """The page's text comes."""
    lab.made["PageReader"][-1].text_ready.emit({"text": text, "total_pages": pages})


# -- which fragment -------------------------------------------------------------------------------------------

def test_it_opens_on_the_start_page_with_what_was_seen_last(lab):
    lab._app.recent = [("T-S 5", sid(5), "a"), ("My file", "970000000000000001", "b")]
    lab.show()
    assert lab.stack.currentWidget() is lab._start
    assert [tile.sys_id for tile in lab._start.recent.tiles] == [sid(5)]        # a file of the reader's is no fragment
    QTest.mouseClick(lab._start.recent.tiles[0], Qt.MouseButton.LeftButton)
    assert lab.stack.currentWidget() is lab.split and lab._anchor_sid == sid(5)


def test_a_fragment_opens_at_its_page_with_what_is_known_of_it(lab):
    lab.set_anchor(opened(1, page=2))
    reader = lab.made["PageReader"][-1]
    assert reader.args[2:4] == (sid(1), 2) and lab.made["lab.DetailsReader"][-1].args[1:] == (sid(1), 2)
    assert lab.coldstart_input.text() == "T-S 1" and lab._panel.card.shelfmark() == "T-S 1"
    lab.made["lab.DetailsReader"][-1].done.emit(sid(1), 2, {"dating": "1100", "width_cm": 10.0})
    assert "1100" in lab._panel.card.what.full_text and lab._anchor_meas["width_cm"] == 10.0
    _text(lab, "שורה א\nשורה ב\nשורה ג")
    assert len([at for at in lab.pane.find.fill_form.boxes if at[1] == "left"]) == 3    # asked beside its own lines


def test_a_late_answer_about_the_last_fragment_is_dropped(lab):
    lab.set_anchor(opened(1))
    joins, details = lab.made["lab._KnownJoinsLoadWorker"][-1], lab.made["lab.DetailsReader"][-1]
    late_joins, late_details = joins.done.slots[0], details.done.slots[0]
    gen = lab._gen
    lab.set_anchor(opened(2))
    assert joins.cancelled and details.cancelled
    late_joins(gen, [{"other_sid": sid(9), "other_shelf": "T-S 9", "source": "user"}])
    late_details(sid(1), 1, {"dating": "STALE"})
    assert lab._known_join_rows == [] and "STALE" not in lab._panel.card.what.full_text


def test_another_fragment_keeps_nothing_of_the_last(lab):
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5), candidate(6)])
    lab.mark(sid(5), "yes")
    lab.pane.open_compare(0)
    lab.set_anchor(opened(2))
    assert lab.triage == {} and lab.filtered == [] and lab.pane.results == [] and lab.pane._compare is None
    assert lab.pane.cards == {}


def test_work_from_a_result_opens_it_at_its_page(lab):
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5, page=4)])
    lab.pane.cards[0].actions["work"].click()
    assert (lab._anchor_sid, lab.anchor_page()) == (sid(5), 4)


def test_a_page_of_a_later_volume_is_worked_from_there(lab, monkeypatch):
    from desktop import joins_workers
    monkeypatch.setattr(joins_workers, "get_volumes_for_sys_id", lambda _sid: ["two", "of them"])
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5, page=4, uid="IE2_P000004_FL24")])
    lab.pane.cards[0].actions["work"].click()
    assert lab.anchor_volume() == "IE2" == lab.made["PageReader"][-1].args[-1]
    asked = []
    lab._texts.read = lambda *what: asked.append(what)
    lab.read_other_page(3, print)
    assert asked == [(sid(5), 3, print, lab._panel.pages.version, "IE2")]
    state = lab.to_state()
    again = make_lab(monkeypatch)
    again.restore_state(state)
    assert again.anchor_volume() == "IE2"
    again.close()


def test_the_box_opens_the_shelfmark_typed(lab, monkeypatch):
    said = []
    monkeypatch.setattr(QMessageBox, "warning", lambda _parent, _title, text: said.append(text))
    known = {"T-S 7": {"sys_id": sid(7)}, "T-S 8": {"options": [{"sys_id": sid(8), "shelfmark": "T-S 8"}]},
             "T-S 9": {"options": [{"sys_id": sid(90), "shelfmark": "T-S 9", "title": "א"},
                                   {"sys_id": sid(91), "shelfmark": "T-S 9", "title": "ב"}]}}
    lab.meta_mgr.resolve_system_by_shelfmark = known.get
    monkeypatch.setattr(QInputDialog, "getItem", lambda _parent, _title, _label, items, *_a: (items[1], True))
    lab.show()
    for typed, there in (("T-S 7", 7), ("T-S 8", 8), ("T-S 9", 91)):
        lab.coldstart_input.setText(typed)
        QTest.keyClick(lab.coldstart_input, Qt.Key.Key_Return)
        assert lab._anchor_sid == sid(there), typed
    lab.coldstart_input.setText("no such")
    lab.btn_open.click()
    assert said == ["Shelfmark not found: no such"] and lab._anchor_sid == sid(91)


@pytest.mark.parametrize("typed", ["", "  "])
def test_an_empty_box_opens_nothing_and_closes_nothing(lab, typed):
    lab.show()
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(2), candidate(3)])
    lab.mark(sid(2), "yes")
    lab.pane.find.choose("text")
    lab.pane.find.search_form.simple.box.setText("אבג")
    for press in (lambda: QTest.keyClick(lab.coldstart_input, Qt.Key.Key_Return), lab.btn_open.click):
        lab.coldstart_input.setText(typed)
        press()
        assert lab.stack.currentWidget() is lab.split and lab._anchor_sid == sid(1)
        assert lab.triage == {sid(2): "yes"} and not lab.pane.find.search_form.is_empty()
        assert not lab.made["PageReader"][-1].cancelled


def test_a_back_with_no_transcription_is_still_the_other_side(lab):
    """One page has a text and two have images: the form learns of the second when the images come."""
    lab.set_anchor(opened(1))
    form, reader = lab.pane.find.fill_form, lab.made["PageReader"][-1]
    reader.text_ready.emit({"text": "\u05d0\u05d1\u05d2", "total_pages": 1})
    assert not form.other_tick.isEnabled()
    reader.images_ready.emit({"images": [{"url": f"https://h/p{n}.jpg"} for n in (1, 2)]})
    assert form.other_tick.isEnabled() and (form.page, form.pages) == (1, 2)


def test_start_over_leaves_nothing_of_the_fragment(lab):
    lab.show()
    assert lab.btn_over.isHidden()                                  # nothing to leave yet
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(2), candidate(3)])
    lab.mark(sid(2), "yes")
    lab.pane.find.choose("fill")
    lab.pane.find.search_form.simple.box.setText("אבג")
    lab.pane.filter_in.setText("T-S")
    assert not lab.btn_over.isHidden()
    lab.btn_over.click()
    assert lab.stack.currentWidget() is lab._start and lab._anchor_sid is None and lab.btn_over.isHidden()
    assert lab.coldstart_input.text() == "" and lab.triage == {} and lab.filtered == [] and lab.pane.results == []
    assert lab.pane.find.search_form.is_empty() and lab.pane.find.fill_form.is_empty() and lab.pane.filter_in.text() == ""


def test_the_manuscript_picked_from_the_shelf_opens(lab):
    lab._cold_start_from_shelf({"sys_id": sid(4), "shelfmark": "T-S 4"})
    assert lab._anchor_sid == sid(4)


# -- how it is opened from elsewhere --------------------------------------------------------------------------

def test_the_look_alikes_open_when_they_are_asked_for(monkeypatch):
    lab = make_lab(monkeypatch, alike=(3, 4))
    lab.set_source("visual")                                        # before there is a fragment: kept
    assert lab.pane._pending_vs is True
    lab.set_anchor(opened(1))
    assert lab.pane._pending_vs is None and lab.pane.find.way == "look"
    lab.pane.find.choose("text")
    lab.set_source("visual")                                        # and at once when they are known
    assert lab.pane.find.way == "look" and lab.pane._pending_vs is None
    lab.close()


def test_asking_for_them_where_there_are_none_waits_for_a_fragment_that_has(lab):
    lab.set_anchor(opened(1))
    lab.set_source("visual")
    assert lab.pane.find.way == "fill" and lab.pane._pending_vs is True


def test_choosing_a_partner_shows_and_hides_its_button(lab):
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5)])
    got = []
    lab.set_pick_callback(lambda *what: got.append(what))
    lab.pane.cards[0].pick_btn.click()
    lab.clear_pick_callback()
    assert got == [(sid(5), "T-S 5")] and lab.pane.cards[0].pick_btn is None


# -- the rest of the program ----------------------------------------------------------------------------------

def test_the_fragments_buttons_reach_the_program(lab):
    lab.set_anchor(opened(1))
    _text(lab, "א")
    lab._panel.pages.next.click()
    for button in lab._panel.buttons.values():
        button.click()
    app = lab._app
    browsed = app.open_result_in_browse_from_table.call_args.args[0]
    assert (browsed["display"]["id"], browsed["display"]["img"]) == (sid(1), 2)     # the page on show
    assert app.show_add_to_list_menu.call_args.args[0] == [{"sys_id": sid(1), "fl_id": "", "img": 2}]
    app.open_anchor_in_puzzle.assert_called_once_with(sid(1))
    app.open_anchor_as_join.assert_called_once_with(sid(1), "T-S 1")
    assert len(lab.made["lab._KnownJoinsLoadWorker"]) == 2          # a join may have been added: read again


def test_a_results_buttons_reach_the_program(lab):
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5, page=3)])
    app = lab._app
    for button in ("browse", "list", "puzzle", "join"):
        lab.pane.cards[0].actions[button].click()
    assert app.open_result_in_browse_from_table.call_args.args[0]["display"]["img"] == 3
    assert app.show_add_to_list_menu.call_args.args[0] == [{"sys_id": sid(5), "fl_id": "", "img": 3}]
    app.open_anchors_in_puzzle.assert_called_once_with([sid(1), sid(5)])
    app.open_anchor_as_join.assert_called_once_with(sid(1), "T-S 1", partner_sys_id=sid(5), partner_shelfmark="T-S 5")


def _headed(sys_id, page, volume_ie=None):
    """A page's own header, which names its image and its volume; page 9 has no transcription and gives the one before it."""
    page = min(page, 8)
    return {"p_num": page, "full_header": f"{sys_id}_{volume_ie or 'IE1'}_P{page:03d}_FL{page}", "total_pages": 9}


def test_browse_opens_the_page_on_show_in_its_volume(monkeypatch):
    """It opened the manuscript at its first image: nothing told Browse which page, or which volume."""
    from desktop import joins_workers
    monkeypatch.setattr(joins_workers, "get_volumes_for_sys_id", lambda sys_id: ["IE1", "IE2"] if sys_id == sid(5) else [])
    lab = make_lab(monkeypatch, searcher=SimpleNamespace(get_browse_page=_headed))
    monkeypatch.setattr(lab, "searcher", lab._app.searcher)
    seen = []
    lab._app.open_result_in_browse_from_table = lambda res: seen.append((res.get("raw_header"), lab._app._browse_open_image))
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5, page=3, uid="IE2_P003_FL3"), candidate(6, page=2)])
    lab.pane.cards[0].actions["browse"].click()
    lab.pane.cards[0]._card_page = 4                    # turned to another page
    lab.pane.cards[0].actions["browse"].click()
    lab.pane.cards[1]._card_page = 9                    # to one with no transcription: its number says which
    lab.pane.cards[1].actions["browse"].click()
    lab._panel.pages.page = 2
    lab._anchor_browse()
    assert seen == [(f"{sid(5)}_IE2_P003_FL3", None), (f"{sid(5)}_IE2_P004_FL4", None), ("", 9),
                    (f"{sid(1)}_IE1_P002_FL2", None)]
    lab.close()


def test_a_look_alike_has_no_page_and_opens_at_its_first(monkeypatch):
    lab = make_lab(monkeypatch, alike=(3,))
    lab.set_anchor(opened(1))
    for worker in lab.made["EnrichWorker"]:
        worker.enriched.emit({})
    lab.pane.view.draw_all()
    lab.pane.cards[0].actions["list"].click()
    lab.pane.cards[0].actions["browse"].click()
    assert lab._app.show_add_to_list_menu.call_args.args[0] == [{"sys_id": sid(3), "fl_id": "", "img": 1}]
    assert lab._app.open_result_in_browse_from_table.call_args.args[0]["display"]["id"] == sid(3)
    lab.close()


# -- the joins it is known to have -------------------------------------------------------------------------------

def test_the_known_joins_come_with_their_pictures(lab, monkeypatch):
    said = []
    monkeypatch.setattr(QMessageBox, "warning", lambda _parent, _title, text: said.append(text))
    lab.set_anchor(opened(1))
    rows = [{"other_sid": sid(5), "other_shelf": "T-S 5", "source": "PGP"}, {"other_sid": "", "other_shelf": "ENA 3", "source": "community"}]
    lab.made["lab._KnownJoinsLoadWorker"][-1].done.emit(lab._gen, rows)
    assert lab.made["lab.ThumbBatchWorker"][-1].args[2] == [sid(5), ""]
    known = lab._panel.known
    known.all.click()
    known.puzzle.click()
    assert [call.args[0] for call in lab._app.open_anchor_in_puzzle.call_args_list] == [sid(1), sid(5)]    # itself first, once
    known.rows[1].buttons["browse"].click()
    assert said == ["Shelfmark not found: ENA 3"]
    known.rows[0].buttons["work"].click()
    assert lab._anchor_sid == sid(5) and lab._known_join_rows == []


def test_a_new_list_of_joins_drops_the_pictures_of_the_last(lab):
    """They come by their place in the list."""
    lab.set_anchor(opened(1))
    worker = lab.made["lab._KnownJoinsLoadWorker"][-1]
    worker.done.emit(lab._gen, [{"other_sid": sid(5), "other_shelf": "T-S 5", "source": "PGP"}])
    first = lab.made["lab.ThumbBatchWorker"][-1]
    worker.done.emit(lab._gen, [])
    assert first.cancelled and lab._thumb_worker is None


# -- the reader's marks ----------------------------------------------------------------------------------------------

def test_the_same_mark_twice_takes_it_off(lab):
    lab.mark(sid(5), "yes")
    lab.mark(sid(5), "no")
    assert lab.triage == {sid(5): "no"}
    lab.mark(sid(5), "no")
    assert lab.triage == {}


# -- a kept session ---------------------------------------------------------------------------------------------------

def _asked(lab):
    """The search is asked on the event loop, when the window is built."""
    for _ in range(20):
        QApplication.processEvents()
    return lab.made["SearchThread"]


def test_a_session_comes_back_as_it_was(monkeypatch, lab):
    lab.set_anchor(opened(1, page=2))
    pane = lab.pane
    pane.find.choose("text")
    pane.find.search_form.simple.box.setText("אבג")
    pane.find.press_find()
    lab.made["SearchThread"][-1].results_signal.emit([result_row(5), result_row(6)])
    lab.mark(sid(5), "maybe")
    pane.filter_in.setText("T-S")
    pane.set_view("table")
    pane.view.order.setCurrentIndex(2)
    state = lab.to_state()

    again = make_lab(monkeypatch)
    again.restore_state(state)
    assert (again._anchor_sid, again.anchor_page()) == (sid(1), 2)
    [search] = _asked(again)
    assert search.args[1] == "אבג"                                  # what was asked is kept, never what was found
    search.results_signal.emit([result_row(5), result_row(6)])
    assert again.triage == {sid(5): "maybe"} and again.pane.filter_in.text() == "T-S"
    assert again.pane.view_mode == "table" and again.pane.find.way == "text"
    assert again.to_state() == state
    again.close()


def test_a_search_of_the_tear_waits_for_the_pages_text(monkeypatch, lab):
    lab.set_anchor(opened(1))
    _text(lab, "שורה א\nשורה ב\nשורה ג")
    lab.pane.find.choose("fill")
    next(iter(lab.pane.find.fill_form.boxes.values())).setText("ברוך")
    lab.pane.find.press_find()
    assert len(lab.made["FillThread"]) == 1
    state = lab.to_state()
    assert state["searched"] == ["fill"]

    again = make_lab(monkeypatch)
    again.restore_state(state)
    _asked(again)
    assert again.made["FillThread"] == []
    _text(again, "שורה א\nשורה ב\nשורה ג")
    assert again.made["FillThread"] == []                           # an edition may take its place yet
    again.made["PageSources"][-1].finished_signal.emit(sid(1), [], {})
    assert len(again.made["FillThread"]) == 1
    _text(again, "שורה א\nשורה ב\nשורה ג")
    again.made["PageSources"][-1].finished_signal.emit(sid(1), [], {})
    assert len(again.made["FillThread"]) == 1                       # once
    again.close()


def test_a_session_of_an_earlier_version_is_read(lab):
    """It had one builder and no ways: its search was one of the texts."""
    lab.restore_state({
        "anchor": {"sys_id": sid(1), "shelfmark": "T-S 1", "img": 3},
        "builder": {"mode_idx": 0, "rows": [{"boxes": ["אבג"], "mods": {}, "start": False, "end": False, "gap": 0}],
                    "global_opts": {"variants": True}},
        "other_builder": {"rows": [{"boxes": ["דהו"], "mods": {}, "start": False, "end": False, "gap": 0}], "global_opts": {}},
        "other_enabled": True, "other_mode_idx": 1, "vs_on": False, "triage": {sid(5): "yes", sid(6): "bogus"},
        "filter_text": "T-S", "tri_filter_idx": 2, "view_mode": "cards", "order": "score"})
    form = lab.pane.find.search_form
    assert lab.anchor_page() == 3 and lab.pane.find.way == "text"
    assert form.other_on() and form.combine() == "OR" and lab.triage == {sid(5): "yes"}
    [search] = _asked(lab)
    assert "אבג" in search.args[1]


@pytest.mark.parametrize("state", [None, {}, {"anchor": {}}, {"anchor": None, "builder": 5}])
def test_a_session_with_no_fragment_brings_nothing_back(lab, state):
    lab.restore_state(state)
    assert lab._anchor_sid is None and _asked(lab) == []


@pytest.mark.parametrize("broken", [{"builder": "x"}, {"builder": {"rows": 7}}, {"triage": None, "tri_filter_idx": 99},
                                    {"fill": [1, 2], "way": "fill"}, {"criteria": "x", "view_mode": 4, "order": 17}])
def test_a_session_that_cannot_be_read_still_opens_its_fragment(lab, broken):
    lab.restore_state({"anchor": {"sys_id": sid(1)}, **broken})
    assert lab._anchor_sid == sid(1)


def test_the_window_is_open_only_while_it_is_seen(lab):
    lab.set_anchor(opened(1))
    assert lab.to_state()["open"] is False
    lab.show()
    assert lab.to_state()["open"] is True
    lab.close()
    assert lab.to_state()["open"] is False and lab._anchor_sid == sid(1)        # hidden, with what it had


def test_the_program_sees_the_searches_that_are_running(lab):
    """It waits for them before it replaces the index (genizah_app._index_readers_busy)."""
    assert lab._search_thread is None and lab._cross_worker is None
    lab.set_anchor(opened(1))
    lab.pane.find.choose("text")
    lab.pane.find.search_form.simple.box.setText("אבג")
    lab.pane.find.press_find()
    assert lab._search_thread is lab.made["SearchThread"][-1]
    lab.close()
    assert lab._search_thread is None
    given_up, = lab.made["SearchThread"]
    given_up.isRunning = lambda: True                               # it was told to stop, and still reads
    assert lab._search_thread is given_up


# -- the window itself -------------------------------------------------------------------------------------------------

def test_enter_presses_none_of_its_buttons(lab):
    lab.show()
    lab.set_anchor(opened(1))
    calls = len(lab._app.method_calls)
    QTest.keyClick(lab, Qt.Key.Key_Return)
    assert len(lab._app.method_calls) == calls and lab.isVisible()


@pytest.mark.parametrize("lang", ["en", "he"])
def test_every_button_without_a_word_is_named(monkeypatch, lang):
    """To a screen reader, and by the pointer."""
    english(monkeypatch, lang)
    lab = make_lab(monkeypatch)
    lab.set_anchor(opened(1))
    show(lab.pane, [candidate(5), candidate(6)])
    lab.made["lab._KnownJoinsLoadWorker"][-1].done.emit(lab._gen, [{"other_sid": sid(5), "other_shelf": "T-S 5", "source": "PGP"}])
    nameless = [button for kind in (QPushButton, QToolButton) for button in lab.findChildren(kind)
                if not button.text().strip() and not (button.accessibleName() and button.toolTip())
                and not button.objectName().startswith("qt_") and button.parent().metaObject().className() != "QLineEdit"]
    assert [f"{type(b).__name__} in {type(b.parent()).__name__}" for b in nameless] == []
    lab.close()


@pytest.mark.parametrize("lang", ["en", "he"])
@pytest.mark.parametrize("width, height", [(900, 680), (1280, 800)])
def test_nothing_is_cut_at_any_size(monkeypatch, lang, width, height):
    """Every button that has a word shows all of it, and nothing sticks out of the window."""
    from desktop.joins_parts import lay_out_now
    english(monkeypatch, lang)
    lab = make_lab(monkeypatch)
    lab.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    lab.resize(width, height)
    lab.show()
    lab.set_anchor(opened(1))
    _text(lab, "שורה א\nשורה ב\nשורה ג")
    for way in ("fill", "text"):
        lab.pane.find.choose(way)
        for _ in range(3):
            QApplication.processEvents()
            lay_out_now()
        for button in lab.findChildren(QPushButton):
            if button.isVisibleTo(lab) and button.text() and button.visibleRegion().boundingRect().isValid():
                assert button.width() >= button.minimumSizeHint().width(), (way, button.text())
        for label in lab.pane.find.findChildren(QLabel):
            if label.isVisibleTo(lab) and label.width():
                assert label.mapTo(lab, label.rect().topRight()).x() <= lab.width(), (way, label.text())
    lab.close()


# -- the program's side: one window, and its session is kept ------------------------------------------------------------

def _main_window() -> str:
    import pathlib
    return (pathlib.Path(__file__).parent.parent / "genizah_app.py").read_text(encoding="utf-8")


def test_the_window_is_made_once_and_read_from_the_session_once():
    """A hidden one made anew lost what it had, and then wrote an empty one at the program's exit."""
    source = _main_window()
    assert "or not self._join_workbench.isVisible()" not in source
    assert "fresh = self._join_workbench is None" in source


def test_a_session_saved_before_the_lab_was_opened_keeps_the_last_one():
    source = _main_window()
    block = source[source.find("# Feature 7: persist Join Lab INPUT state"):]
    block = block[:block.find("save_session_state(state_dict)")]
    assert "load_session_state()" in block and "state_dict['join_lab'] = _prior['join_lab']" in block
