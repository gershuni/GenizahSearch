# -*- coding: utf-8 -*-
"""The desktop Joins Lab's searches (desktop/joins_pane.py): what each way runs, what it keeps, and that nothing
of a search given up reaches the results of another.

The real pane on a stand-in window; the searches are stand-ins whose signals the test sends
(joins_lab_desktop.py). Their real classes: test_join_workbench_cross_side_worker.py and
test_join_workbench_worker_lifetime_qt.py.
"""
from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtWidgets import QApplication, QMessageBox  # noqa: E402

from joins_lab_desktop import (  # noqa: E402
    ANCHOR, candidate, english, look_alike, make_pane, result_row, show, shown, sid,
)

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only


@pytest.fixture(autouse=True)
def in_english(monkeypatch):
    english(monkeypatch)


@pytest.fixture
def pane(monkeypatch):
    return make_pane(monkeypatch)


def _text(pane, words="אבג", **more):
    """The reader types *words* in the search of the texts and presses Find: the search it started."""
    pane.find.choose("text")
    pane.find.search_form.simple.box.setText(words)
    for name, value in more.items():
        getattr(pane.find.search_form.simple, name).choose(value)
    pane.find.press_find()
    return pane.made["SearchThread"][-1]


def _both_sides(pane, combine="narrow"):
    """The same with the leaf's other side."""
    form = pane.find.search_form
    pane.find.choose("text")
    form.simple.box.setText("אבג")
    form.set_other_on(True)
    form.other.lines[0].box.setText("דהו")
    getattr(form, combine).setChecked(True)
    pane.find.press_find()
    return pane.made["SearchThread"][-1]


def _torn(n, places, score, **more):
    lines = [["אבג דהו", [[0, 3]]]]
    return result_row(n, score=score, torn={"places": places, "of": 3, "sides": 1, "back": 0, "lines": lines}, **more)


def _known(pane):
    """The sizes and domains that were asked for come, with nothing in them."""
    for worker in pane.made["EnrichWorker"]:
        if not worker.cancelled:
            worker.enriched.emit({})


# -- a search of the texts --------------------------------------------------------------------------------

def test_find_runs_what_the_form_says_over_the_genizah_alone(pane):
    thread = _text(pane, "אבג דהו", between=2, page="first")
    searcher, query, mode, between = thread.args
    assert (searcher, query, mode, between) == (pane.wb.searcher, "אבג דהו", "literal", 2)
    assert thread.kwargs == {"responsa_options": None, "restrict_sys_ids": None, "text_position": "first_lines", "corpus_scope": "genizah"}
    assert thread.started and pane.find.running() and not pane.find.form_open()
    assert pane.view.said_nothing() == "Searching..."


def test_the_results_take_the_lists_place_without_the_fragment_itself(pane):
    thread = _text(pane)
    thread.results_signal.emit([result_row(1), {**result_row(2), "display": {**result_row(2)["display"], "id": ANCHOR}},
                                result_row(3), result_row(3)])
    assert shown(pane) == [1, 3]                                    # one of each page
    assert not pane.find.running() and pane._search_thread is None
    assert pane.view.count.text() == "2 results" and pane.view.note.isHidden()
    assert not pane.view.isHidden()


def test_the_first_results_show_early_and_the_list_does_not_move_until_the_end(pane):
    thread = _text(pane)
    thread.preview_signal.emit([])                                  # nothing yet: still "Searching..."
    assert pane.view.said_nothing() == "Searching..."
    thread.preview_signal.emit([result_row(5)])
    assert shown(pane) == [5] and pane.find.running()
    thread.preview_signal.emit([result_row(1), result_row(5)])
    assert shown(pane) == [5]
    thread.results_signal.emit([result_row(1), result_row(2), result_row(5)])
    assert shown(pane) == [1, 2, 5]


@pytest.mark.parametrize("view", ["rows", "pictures"])
def test_the_list_stays_where_the_reader_is_when_the_rest_come(pane, view):
    """More results stand over the one being read, and it does not move on the screen."""
    text = "\n".join(["אבג דהו " * 30] * 4)                          # lines that are folded
    pane.set_view(view)
    pane.resize(900, 700)
    pane.show()
    thread = _text(pane)
    thread.preview_signal.emit([result_row(n, text=text) for n in range(10, 28)])
    pane.view.draw_all()
    bar = pane.view.stack.currentWidget().verticalScrollBar()

    def read():
        """Where the one being read stands on the screen."""
        return next(card.y() for card in pane.cards.values() if card.sid == sid(19)) - bar.value()
    bar.setValue(pane.cards[9].y() + 7)
    assert read() == -7
    thread.results_signal.emit([result_row(n, text=text) for n in range(5, 60)])
    assert shown(pane)[0] == 5 and read() == -7
    thread = _text(pane)                                            # at the top, the best stand at the top
    thread.preview_signal.emit([result_row(n, text=text) for n in range(10, 28)])
    pane.view.draw_all()
    thread.results_signal.emit([result_row(n, text=text) for n in range(5, 60)])
    assert bar.value() == 0
    pane.hide()


def test_no_results_say_what_to_try(pane):
    thread = _text(pane)
    thread.results_signal.emit([])
    assert pane.view.said_nothing() == "No candidates found. Try different lines or broader terms."
    assert pane.view.bar.isHidden() and pane.view.filters.isHidden()        # nothing to sort, filter or export


def test_a_search_the_engine_refuses_says_why(pane):
    thread = _text(pane)
    thread.results_signal.emit([result_row(1)])
    refused = _text(pane, "א*ב*ג")
    refused.error_signal.emit("A word may have one star.")
    assert pane.view.said_nothing() == "A word may have one star."
    assert shown(pane) == [] and not pane.find.running()


def test_stop_shows_what_was_found_and_says_they_are_not_all(pane):
    thread = _text(pane)
    pane.find.stop_button.click()
    assert thread.cancel_flag and pane.find.running() and not pane.find.stop_button.isEnabled()
    pane.find.stop_button.click()                                   # the engine is asked once
    thread.progress_signal.emit(10, 100)
    assert pane.find.pages.full_text == "Stopping…"
    thread.results_signal.emit([result_row(1)])
    assert shown(pane) == [1] and pane.view.note.full_text == "Partial results"

    stopped = _text(pane)
    pane.find.stop_button.click()
    stopped.results_signal.emit([])
    assert pane.view.said_nothing() == "Search stopped"


def test_progress_counts_the_pages_read(pane):
    thread = _text(pane)
    thread.progress_signal.emit(12_500, 50_000)
    assert pane.find.pages.full_text == "12,500 of 50,000 pages read"
    assert pane.find.progress.value() == pane.find.progress.maximum() // 4


# -- a search given up --------------------------------------------------------------------------------------

def test_nothing_of_an_earlier_search_reaches_a_newer_one(pane):
    first = _text(pane)
    late = {name: list(getattr(first, name).slots) for name in ("results_signal", "error_signal", "preview_signal", "progress_signal")}
    second = _text(pane, "דהו")
    assert first.cancel_flag and first.cancelled                    # and it is told to stop
    # What Qt had queued before the disconnect still arrives.
    late["results_signal"][0]([result_row(1)])
    late["preview_signal"][0]([result_row(1)])
    late["error_signal"][0]("late")
    late["progress_signal"][0](1, 2)
    assert shown(pane) == [] and pane.find.running() and pane.find.pages.full_text == "Searching..."
    second.results_signal.emit([result_row(2)])
    assert shown(pane) == [2]


def test_another_fragment_gives_the_search_up_and_keeps_nothing(pane):
    thread = _text(pane)
    late = thread.results_signal.slots[0]
    pane.wb.triage.clear()
    pane.forget_fragment()
    assert thread.cancelled and not pane.find.running() and pane.searched() == []
    late([result_row(1)])
    assert pane.results == [] and pane.wb.filtered == []


def test_clearing_gives_its_search_up(pane):
    thread = _text(pane)
    pane.find.clear_search()
    assert thread.cancelled and pane.searched() == [] and pane.find.form_open()
    assert pane.find.search_form.is_empty()


def test_the_window_closing_gives_the_searches_up(pane):
    thread = _both_sides(pane)
    thread.results_signal.emit([result_row(1)])
    [cross] = pane.made["CrossSideWorker"]
    pane.shutdown_background_workers()
    assert cross.cancelled and pane._cross_worker is None and pane._search_thread is None


def test_a_search_given_up_for_another_is_not_said_to_have_ended(pane):
    """Its first results stay and say that they are not all; without any, nothing says that no page has the words."""
    fill = SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={})
    for early, said in (([result_row(1)], ""), ([], "Search stopped")):
        _text(pane).preview_signal.emit(early)
        pane.find.choose("fill")
        pane.start_search(fill)
        pane.made["FillThread"][-1].results_signal.emit([_torn(5, 1, 2.0)])
        pane.find.choose("text")
        assert shown(pane) == [1][:len(early)] and pane.view.said_nothing() == said and not pane.find.running()
        assert pane.view.note.full_text == "Partial results"


@pytest.mark.parametrize("early, said", [([result_row(1)], ""), ([], "Search stopped")])
def test_a_window_closed_while_it_searches_opens_on_what_was_found(pane, early, said):
    _text(pane).preview_signal.emit(early)
    pane.shutdown_background_workers()
    assert shown(pane) == [1][:len(early)] and pane.view.said_nothing() == said and pane.view.note.full_text == "Partial results"


def test_a_search_of_the_look_alikes_that_was_stopped_does_not_say_that_none_match(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    thread = _text(pane)
    pane.find.stop_button.click()
    thread.results_signal.emit([])
    assert pane.view.said_nothing() == "Search stopped"


def test_a_search_given_up_is_known_until_it_ends(pane):
    """It reads the index until it notices, and the index is replaced only when nothing reads it."""
    first, runs = _text(pane), [True]
    first.isRunning = lambda: runs[0]
    pane.find.clear_search()
    assert pane._search_thread is None and pane.given_up() is first
    _both_sides(pane).results_signal.emit([result_row(1)])
    assert pane.given_up() is first
    runs[0] = False
    assert pane.given_up() is None
    [cross] = pane.made["CrossSideWorker"]
    cross.isRunning = lambda: True
    pane.find.stop_button.click()
    assert pane.given_up() is cross


# -- the leaf's other side -----------------------------------------------------------------------------------

def test_the_other_side_is_searched_after_this_one(pane):
    thread = _both_sides(pane)
    assert thread.preview_signal.slots == []                        # a row is a result only after its other side
    thread.results_signal.emit([result_row(1), result_row(2)])
    [cross] = pane.made["CrossSideWorker"]
    executor, base, other, _options, combine, _pattern = cross.args
    assert executor is pane.executor and [c.sys_id for c in base] == [sid(1), sid(2)] and combine == "AND"
    assert "דהו" in other.rows[0].term
    assert pane.find.running() and shown(pane) == []
    cross.done.emit(SimpleNamespace(candidates=(candidate(2),), note=""))
    assert shown(pane) == [2] and not pane.find.running()


def test_with_no_results_here_only_or_searches_the_other_side(pane):
    _both_sides(pane, "narrow").results_signal.emit([])
    assert pane.made["CrossSideWorker"] == [] and not pane.find.running()
    _both_sides(pane, "widen").results_signal.emit([])
    [cross] = pane.made["CrossSideWorker"]
    assert cross.args[4] == "OR"


def test_a_page_found_by_its_other_side_alone_is_a_result_too(pane):
    """The engine gives it no text match of its own (shared.joins_lab.apply_cross_side)."""
    from shared.joins_lab import normalize_candidate
    pane._vs_cands = [look_alike(9)]
    _both_sides(pane, "widen").results_signal.emit([result_row(1)])
    beside = normalize_candidate({**result_row(1, page=2), "_via_other_side": True})
    pane.made["CrossSideWorker"][0].done.emit(SimpleNamespace(candidates=(candidate(1), beside), note=""))
    assert [(c.sys_id, c.page) for c in pane.wb.filtered] == [(sid(1), 1), (sid(1), 2)]


def test_a_late_answer_of_the_other_side_is_dropped(pane):
    _both_sides(pane).results_signal.emit([result_row(1)])
    [cross] = pane.made["CrossSideWorker"]
    late = cross.done.slots[0]
    pane.find.search_form.set_other_on(False)
    newer = _text(pane, "דהו")
    assert cross.cancelled
    newer.results_signal.emit([result_row(7)])
    late(SimpleNamespace(candidates=(candidate(1),), note=""))
    assert shown(pane) == [7]


def test_stop_while_the_other_side_is_searched_shows_this_side(pane):
    _both_sides(pane).results_signal.emit([result_row(1), result_row(2)])
    [cross] = pane.made["CrossSideWorker"]
    pane.find.stop_button.click()
    assert cross.cancelled and not pane.find.running() and shown(pane) == [1, 2]
    assert pane.view.note.full_text == "Partial results · The other side was not checked"


def test_results_whose_other_side_was_not_checked_say_so(pane, monkeypatch):
    """The line over them says that both sides were asked for."""
    unchecked = "The other side was not checked"
    thread = _both_sides(pane)
    pane.find.stop_button.click()                                   # Stop, while this side is searched
    thread.results_signal.emit([result_row(1)])
    assert pane.made["CrossSideWorker"] == [] and shown(pane) == [1] and unchecked in pane.view.note.full_text

    _both_sides(pane).results_signal.emit([result_row(2)])          # given up for another search
    pane.find.choose("fill")
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={}))
    assert unchecked not in pane.view.note.full_text
    pane.find.choose("text")
    assert shown(pane) == [2] and unchecked in pane.view.note.full_text

    monkeypatch.setattr(QMessageBox, "warning", lambda *_said: None)
    _both_sides(pane).results_signal.emit([result_row(3)])          # refused
    pane.made["CrossSideWorker"][-1].refused.emit("A word may have one star.")
    pane.made["CrossSideWorker"][-1].done.emit(SimpleNamespace(candidates=(candidate(3),), note=""))
    assert pane.view.note.full_text == unchecked

    _both_sides(pane).results_signal.emit([result_row(4)])          # checked
    pane.made["CrossSideWorker"][-1].done.emit(SimpleNamespace(candidates=(candidate(4),), note=""))
    assert shown(pane) == [4] and pane.view.note.isHidden()


def test_the_fragment_is_not_found_by_its_own_other_side(pane):
    from shared.joins_lab import normalize_candidate
    _both_sides(pane, "widen").results_signal.emit([result_row(1)])
    own = result_row(5, page=2)
    own["display"]["id"] = ANCHOR
    pane.made["CrossSideWorker"][0].done.emit(SimpleNamespace(
        candidates=(candidate(1), normalize_candidate({**own, "_via_other_side": True})), note=""))
    assert shown(pane) == [1]


def test_an_other_side_that_is_refused_is_said_and_this_side_stays(pane, monkeypatch):
    said = []
    monkeypatch.setattr(QMessageBox, "warning", lambda _parent, title, text: said.append((title, text)))
    _both_sides(pane).results_signal.emit([result_row(1)])
    [cross] = pane.made["CrossSideWorker"]
    cross.refused.emit("A word may have one star.")
    cross.done.emit(SimpleNamespace(candidates=(candidate(1),), note=""))
    assert said == [("Other side", "A word may have one star.")] and shown(pane) == [1]


# -- the words at the tear -------------------------------------------------------------------------------------



def test_the_fill_search_sorts_by_the_fit_and_says_how_much_was_found(pane):
    from desktop.joins_pane import FILL
    ask = SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={"height": "same"})
    pane._vs_cands = [look_alike(3)]
    pane.find.choose("fill")
    pane.start_search(ask)
    [thread] = pane.made["FillThread"]
    assert thread.args == (pane.wb.searcher, ["p"], {"height": "same"}, ANCHOR, [sid(3)], None)
    thread.results_signal.emit([_torn(1, 1, 2.0), _torn(2, 3, 9.0), _torn(3, 2, 5.0)])
    assert shown(pane) == [2, 3, 1]
    assert pane.view.order.itemText(0) == "Closest fit"
    first, second = pane.wb.filtered[:2]
    assert pane.fit_of(first)["places"] == 3 and second.via_vs and not first.via_vs
    assert pane.find.way == FILL


def test_a_page_found_twice_has_the_account_of_its_best_fit(pane):
    pane.find.choose("fill")
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={}))
    pane.made["FillThread"][-1].results_signal.emit([_torn(1, 3, 9.0), _torn(2, 2, 5.0), _torn(1, 1, 2.0)])
    assert shown(pane) == [1, 2] and pane.fit_of(pane.wb.filtered[0])["places"] == 3


def test_no_page_with_the_words_offers_to_ask_for_less(pane, monkeypatch):
    asked = []
    monkeypatch.setattr(pane.find.fill_form, "none_found", lambda: ("Nothing has them.", [("Search with less", lambda: asked.append("less"))]))
    monkeypatch.setattr(pane.find, "press_find", lambda: asked.append("again"))
    pane.find.choose("fill")
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={}))
    pane.made["FillThread"][-1].results_signal.emit([])
    assert pane.view.said_nothing() == "Nothing has them."
    from PyQt6.QtWidgets import QPushButton
    [button] = pane.view.nothing.findChildren(QPushButton)
    button.click()
    assert asked == ["less", "again"]


# -- by what it looks like -------------------------------------------------------------------------------------

@pytest.fixture
def alike(monkeypatch):
    """A suggestions file with two look-alikes of the fragment."""
    import shared.visual_similarity_service as vs
    rows = [{"alma_id": sid(n), "svm_score": 10.0 - n, "rank": n} for n in (1, 2)]
    service = SimpleNamespace(is_available=lambda: True, has_suggestions=lambda s: s == ANCHOR,
                              get_suggestions=lambda s, _most: list(rows) if s == ANCHOR else [])
    monkeypatch.setattr(vs, "get_vs_service", lambda: service)
    return service


def test_a_fragment_with_look_alikes_opens_on_them(pane, alike):
    pane.wb.meta_mgr = SimpleNamespace(csv_bank={sid(1): {"shelfmark": "T-S K1", "title": "ספר", "library_code": "CUL"}})
    pane._on_anchor_set()
    assert pane.find.way == "look" and pane.find.ways["look"].said() == "2 suggestions"
    _known(pane)
    assert [(c.shelfmark, c.library_code, c.title) for c in pane.wb.filtered] == [("T-S K1", "CUL", "ספר"), (sid(2), "", "")]
    assert pane.view.order.itemText(0) == "Most similar" and pane.view.alike.isHidden()


def test_a_fragment_with_none_opens_on_the_missing_words(pane, alike):
    pane.wb._anchor_sid = sid(77)
    pane._on_anchor_set()
    assert pane.find.way == "fill" and pane.find.form_open()
    assert not pane.find.ways["look"].isEnabled() and pane.find.ways["look"].said() == "No suggestions for this fragment"


def test_a_result_that_is_also_a_look_alike_says_so_and_can_be_shown_alone(pane):
    pane._vs_cands = [look_alike(2), look_alike(9)]
    _text(pane).results_signal.emit([result_row(1), result_row(2), result_row(3)])
    assert shown(pane) == [2, 1, 3]                                 # it stands first; 9 was not found by the words
    assert [c.via_vs for c in pane.wb.filtered] == [True, False, False]
    assert not pane.view.alike.isHidden() and pane.view.alike.text().endswith("(1)")
    pane.view.alike.click()
    assert shown(pane) == [2] and pane.view.count.text() == "1 of 3 results"


@pytest.mark.parametrize("lang, said", [
    ("en", ["1 result", "0 of 1 result", "2 results", "1 of 1,200 results"]),
    ("he", ["תוצאה אחת", "0 מתוך תוצאה אחת", "2 תוצאות", "1 מתוך 1,200 תוצאות"])])
def test_the_count_is_of_results(pane, monkeypatch, lang, said):
    from desktop import joins_results
    from shared.genizah_translations import TRANSLATIONS
    monkeypatch.setattr(joins_results, "tr", lambda text: TRANSLATIONS[text] if lang == "he" else text)
    counts = []
    for shown_now, found in ((1, 1), (0, 1), (2, 2), (1, 1200)):
        pane.view.show_count(shown_now, found)
        counts.append(pane.view.count.text())
    assert counts == said


def test_only_the_look_alikes_can_be_asked_for_before_the_search(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    search = _text(pane)
    assert search.kwargs["restrict_sys_ids"] == {sid(1), sid(2)}    # they are asked, not the whole Genizah
    search.results_signal.emit([result_row(1)])
    assert shown(pane) == [1] and pane.view.alike.isChecked()
    pane.view.alike.click()                                         # the same choice, among the results
    again = pane.made["SearchThread"][-1]
    assert again is not search and pane.find.running() and again.args[1] == search.args[1]
    assert again.kwargs["restrict_sys_ids"] is None and not pane.find.alike_only.isChecked()
    again.results_signal.emit([result_row(1), result_row(5)])
    assert shown(pane) == [1, 5]
    pane.view.alike.click()                                         # all are here: nothing more to search
    assert shown(pane) == [1] and pane.made["SearchThread"][-1] is again
    pane._clear_filters()
    assert shown(pane) == [1, 5] and not pane.view.alike.isChecked() and not pane.find.alike_only.isChecked()
    assert pane.made["SearchThread"][-1] is again


def test_the_missing_words_are_looked_for_in_the_look_alikes_alone(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("fill")
    pane.find.alike_only.click()
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="", other=None, places=("p",), fill={}))
    search = pane.made["FillThread"][-1]
    assert search.args[-1] == {sid(1), sid(2)}
    search.results_signal.emit([_torn(1, 1, 2.0)])
    assert shown(pane) == [1]
    pane.view.alike.click()                                         # not only they: the rest is searched
    again = pane.made["FillThread"][-1]
    assert again is not search and again.args[-1] is None and again.args[1] == ["p"]
    again.results_signal.emit([_torn(1, 1, 2.0), _torn(5, 3, 9.0)])
    assert shown(pane) == [5, 1]


def test_the_choice_taken_off_beside_the_words_searches_when_the_results_are_asked_for(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    search = _text(pane)
    search.results_signal.emit([result_row(1)])
    pane.find.unfold()
    pane.find.alike_only.click()
    assert pane.find.form_open() and not pane.find.running()        # the reader is at the form
    pane.find.fold()                                                # back to the results
    assert pane.find.running() and pane.made["SearchThread"][-1] is not search
    pane.made["SearchThread"][-1].results_signal.emit([result_row(1), result_row(5)])
    assert shown(pane) == [1, 5] and len(pane.made["SearchThread"]) == 2


def test_with_no_look_alike_among_the_results_the_choice_is_shown_and_undone(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    _text(pane).results_signal.emit([])
    assert shown(pane) == [] and pane.view.alike.isEnabled() and pane.view.alike.text().endswith("(0)")
    said, [(clear, _act)] = pane._why_empty()
    assert said == "No candidates match these filters." and clear == "Clear all"
    pane.view.alike.click()
    pane.made["SearchThread"][-1].results_signal.emit([result_row(5)])
    assert shown(pane) == [5] and not pane.view.alike.isHidden() and not pane.view.alike.isEnabled()


def test_the_other_side_is_kept_to_the_look_alikes_too(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    _both_sides(pane, "widen").results_signal.emit([result_row(1)])
    [cross] = pane.made["CrossSideWorker"]
    assert cross.kwargs == {"among": {sid(1), sid(2)}}


def test_the_choice_does_not_stay_for_another_fragment(pane, alike):
    pane._on_anchor_set()
    pane.find.choose("text")
    pane.find.alike_only.click()
    pane.forget_fragment()
    assert not pane.find.alike_only.isChecked() and not pane.view.alike.isChecked()


def test_each_way_keeps_what_it_found(pane, alike):
    pane._on_anchor_set()
    _known(pane)
    _text(pane).results_signal.emit([result_row(5)])
    pane.find.choose("look")
    assert shown(pane) == [1, 2]
    pane.find.choose("text")
    assert shown(pane) == [5] and len(pane.made["SearchThread"]) == 1       # not searched again


def test_a_search_goes_on_while_another_way_is_open(pane, alike):
    pane._on_anchor_set()
    thread = _text(pane)
    pane.find.choose("look")
    thread.results_signal.emit([result_row(5)])
    assert shown(pane) == [1, 2] and not pane.find.running()
    pane.find.choose("text")
    assert shown(pane) == [5]


def test_until_a_ways_results_are_ready_the_last_ways_are_not_under_its_name(monkeypatch, alike):
    pane = make_pane(monkeypatch, catalogue=True)
    import shared.fjms_service as fjms
    monkeypatch.setattr(fjms, "get_fjms_service", lambda: object())
    pane._on_anchor_set()
    _known(pane)
    _text(pane).results_signal.emit([result_row(5)])
    _known(pane)
    pane._enrich.clear()                                            # what is known of the look-alikes is read again
    pane.find.choose("look")
    assert shown(pane) == [] and pane.view.said_nothing() == "Loading..." and not pane.view.export.isEnabled()
    _known(pane)
    assert shown(pane) == [1, 2] and pane.view.export.isEnabled()


def test_a_filter_is_kept_until_the_search_has_ended(pane):
    pane.facet_chosen["libraries"] = {"JTS"}
    thread = _text(pane)                                            # nothing found yet
    thread.preview_signal.emit([result_row(1)])                     # and none of the first is JTS's
    assert pane.facet_chosen["libraries"] == {"JTS"}
    thread.results_signal.emit([result_row(1), result_row(2, library="JTS")])
    assert shown(pane) == [2]

    stopped = _text(pane)
    pane.find.stop_button.click()
    stopped.results_signal.emit([result_row(1)])
    assert pane.facet_chosen["libraries"] == {"JTS"}
    _text(pane).results_signal.emit([result_row(1)])                # all of them, and none is
    assert pane.facet_chosen["libraries"] == set() and shown(pane) == [1]


def test_look_alikes_asked_for_from_elsewhere_open_when_they_are_known(pane, alike):
    assert pane.apply_source("visual") is False                     # not known yet
    pane._pending_vs = True
    pane._on_anchor_set()
    assert pane._pending_vs is None and pane.find.way == "look"
    assert pane.apply_source("text") is True and pane.find.way == "look"        # a plain open changes nothing


def test_the_suggestions_file_gone_says_so(pane, monkeypatch):
    import shared.visual_similarity_service as vs
    monkeypatch.setattr(vs, "get_vs_service", lambda: SimpleNamespace(is_available=lambda: False))
    pane._on_anchor_set()
    assert pane.find.way == "fill" and pane.find.ways["look"].said() == "Not available now"


# -- the ticked ones, and the workbook ---------------------------------------------------------------------------

def test_ticks_go_by_page_and_only_what_is_shown_stays_ticked(pane, monkeypatch):
    show(pane, [candidate(n) for n in range(1, 31)])                # more than a page of results
    view, app = pane.view, pane.wb._app
    assert view.strip.isHidden()
    pane.cards[0]._sel_chk.click()
    pane.cards[3]._sel_chk.click()
    assert not view.strip.isHidden() and view.ticked.text() == "2 selected"
    view.puzzle_btn.click()
    app.open_anchors_in_puzzle.assert_called_once_with([ANCHOR, sid(1), sid(4)])
    view.list_btn.click()
    items = app.show_add_to_list_menu.call_args.args[0]
    assert [item["sys_id"] for item in items] == [sid(1), sid(4)]

    pane.filter_in.setText("T-S 4")                                 # 4 alone
    pane.filters_changed()
    assert shown(pane) == [4] and view.ticked.text() == "1 selected"
    pane._clear_filters()
    monkeypatch.setattr("shared.shown_shelfmark._renamed", {sid(7): ("Ms. 222", "T-S 7")})
    pane.filter_in.setText("ms. 222")                               # what 7 was shown by before
    pane.filters_changed()
    assert shown(pane) == [7]
    pane._clear_filters()
    view.all_tick.click()
    assert len(pane.ticked()) == 30                                 # every page of the list
    view.untick.click()
    assert pane.ticked() == [] and view.strip.isHidden() and not pane.cards[0]._sel_chk.isChecked()


@pytest.fixture
def workbook(monkeypatch, tmp_path):
    """What the export wrote, and what it was asked to write."""
    import desktop.export_save as saved
    import genizah_app
    from PyQt6.QtWidgets import QFileDialog
    asked = {}

    def build(**how):
        asked.update(how)
        return b"xlsx"
    monkeypatch.setattr(genizah_app, "_build_search_results_xlsx_bytes", build)
    monkeypatch.setattr(QFileDialog, "getSaveFileName", lambda _parent, _title, name, _kinds: (
        asked.update(name=name), (str(tmp_path / "out"), ""))[1])
    monkeypatch.setattr(QMessageBox, "information", lambda *_a: None)
    monkeypatch.setattr(saved, "save_export", lambda _parent, path, _write: asked.update(path=path) or path)
    return asked


def test_the_export_has_the_ticked_ones_else_all_shown(pane, workbook):
    _text(pane, "אבג").results_signal.emit([result_row(1), result_row(2), result_row(3)])
    pane.view.draw_all()
    pane.wb.triage.update({sid(1): "yes", sid(3): "no"})
    pane.view.export.click()
    assert [row["sys_id"] for row in workbook["results"]] == [sid(1), sid(2), sid(3)]
    assert workbook["name"] == "joins_candidates_T-S_NS_157.175.xlsx" and workbook["path"].endswith("out.xlsx")
    assert (workbook["search_query"], workbook["search_mode"]) == ("אבג", "Joins Lab — Search the texts (✓1 ?0 ✗1)")
    pane.cards[1]._sel_chk.click()
    pane.view.export_ticked.click()
    assert [row["sys_id"] for row in workbook["results"]] == [sid(2)]


def test_a_search_with_no_query_of_its_own_is_said_in_words_in_the_workbook(pane, workbook):
    pane.find.choose("fill")
    pane.start_search(SimpleNamespace(way="fill", hits=(), query="", sentence="Line 3 ends with <b>ברוך</b>", other=None,
                                      places=("p",), fill={}))
    pane.made["FillThread"][-1].results_signal.emit([_torn(1, 1, 2.0)])
    pane._export_xlsx()
    assert workbook["search_query"] == "Line 3 ends with ברוך"


def test_the_workbook_says_the_other_side_and_that_results_are_partial(pane):
    _text(pane, "אבג").results_signal.emit([result_row(1)])
    assert pane._what_was_searched() == ("Search the texts", "אבג")
    thread = _both_sides(pane)
    pane.find.stop_button.click()
    thread.results_signal.emit([result_row(1)])
    _way, said = pane._what_was_searched()
    assert "אבג" in said and "דהו" in said and said.endswith("Partial results · The other side was not checked")


def test_with_nothing_shown_nothing_is_exported(pane, workbook):
    pane._export_xlsx()
    assert workbook == {}


# -- choosing a result for another window ---------------------------------------------------------------------------

def test_select_as_partner_gives_the_result_back(monkeypatch):
    got = []
    pane = make_pane(monkeypatch, _pick_callback=lambda sys_id, shelf: got.append((sys_id, shelf)))
    show(pane, [candidate(1), candidate(2)])
    assert pane.cards[1].pick_btn.text() == "Select as partner"
    pane.cards[1].pick_btn.click()
    assert got == [(sid(2), "T-S 2")]
    pane.wb._pick_callback = None
    pane.render_results()
    assert pane.cards[1].pick_btn is None


def test_the_buttons_of_a_result_are_the_windows(pane):
    done = []
    for name in ("open_result_in_browse", "open_result_in_puzzle", "open_result_as_join", "work_from"):
        setattr(pane.wb, name, lambda c, *_page, name=name: done.append((name, c.sys_id)))
    pane.wb.open_result_in_list = lambda c, button: done.append(("open_result_in_list", c.sys_id, button is pane.cards[0].actions["list"]))
    show(pane, [candidate(1)])
    for button in list(pane.cards[0].actions.values()):
        button.click()
    assert done == [("open_result_in_browse", sid(1)), ("open_result_in_list", sid(1), True), ("open_result_in_puzzle", sid(1)),
                    ("open_result_as_join", sid(1)), ("work_from", sid(1))]
