# -*- coding: utf-8 -*-
"""The desktop Joins Lab's search forms: what a reader types is what the engine is asked, the sentence says the
same, and a session kept by the old form opens in the new one (desktop/joins_sentence.py, joins_search_form.py,
joins_fill_form.py). What a result marks: desktop/joins_marks.py."""
from __future__ import annotations

import re
import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6")
from PyQt6.QtWidgets import QApplication

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui

from desktop import joins_marks as marks
from desktop import joins_sentence as said
from desktop.joins_fill_form import (
    FillForm, height, none_with_signs, other_page, own_lines, page_lines, places_of_lines, torn_sides,
)
from desktop.joins_search_form import SearchForm
from desktop.ui_widgets import ElidingLabel
from genizah_core import tr
from shared.joins_lab import Candidate, compose
from shared.torn_lines import MAX_PLACES, MAX_WORDS, PLACES_LIMIT, WORDS_LIMIT


def _plain(sentence):
    return re.sub(r"<[^>]+>|[\u2066-\u2069]", "", sentence)


# -- a line of words -----------------------------------------------------------------------------------

@pytest.mark.parametrize("text, mods, term", [
    ("\u05dc\u05e9\u05d5\u05df \u05d6\u05db\u05d5\u05ea", {}, "\u05dc\u05e9\u05d5\u05df \u05d6\u05db\u05d5\u05ea"),
    ("\u05d0 / \u05d1", {}, "(\u05d0/\u05d1)"),
    ("\u05d0/\u05d1", {"prefix": True}, "#(\u05d0/\u05d1)"),
    ("\u05d2 \u05d0/\u05d1", {"suffix": True}, "\u05d2# (\u05d0/\u05d1)#"),
    ("\u05d0", {"plene": True, "prefix": True, "wildcard_suffix": True}, "#%\u05d0*"),
    ("\u05d0", {"negation": True, "plene": True}, "-\u05d0"),
    ("\u05d0/\u05d1", {"wildcard_prefix": True}, "(\u05d0/\u05d1)"),
    ("\u05d0", {"wildcard_prefix": True}, "*\u05d0"),
    ("#(\u05d0/\u05d1)", {}, "#(\u05d0/\u05d1)"),
    (" / ", {}, ""),
])
def test_a_line_is_written_in_the_advanced_syntax(text, mods, term):
    assert said.line_term(text, mods) == term


def _line(text, place="any", gap=0, **mods):
    return {"text": text, "mods": mods, "place": place, "gap": gap}


def test_an_empty_line_between_two_is_a_line_that_may_hold_anything():
    side = said.side_query([_line(""), _line("\u05d0", gap=1), _line("", gap=0), _line("\u05d1"), _line("")])
    assert [row.term for row in side.rows] == ["\u05d0", "\u05d1"] and side.rows[0].gap_to_next == 2
    assert compose(side)[0] == "\u05d0 [|2] \u05d1"
    assert said.side_query([_line(""), _line(" / ")]) is None


def test_a_mark_typed_beside_a_word_is_its_place_in_the_line():
    side = said.side_query([_line("|\u05d0 \u05d1")])
    assert (side.rows[0].line_start, side.rows[0].line_end, side.rows[0].term) == (True, False, "\u05d0 \u05d1")
    assert [row.term for row in said.side_query([_line("\u05d0| \u05d1")]).rows] == ["\u05d0", "\u05d1"]


def test_the_sentence_says_the_lines_and_counts_the_ones_between():
    text = _plain(said.lines_sentence([_line("\u05d0", "start"), _line("\u05d1", "end", gap=1), _line("\u05d2", "whole")],
                                      "start", True, [_line("\u05d3")], "OR"))
    for part in (tr("a line starts with {words}").format(words="\u05d0"), tr("the next line ends with {words}").format(words="\u05d1"),
                 tr("{gap}, a line is {words}").format(gap=tr("after one more line"), words="\u05d2"),
                 tr("The words open the page."), tr("Other spellings count too."),
                 tr("Or, on the other side of the leaf, {clauses}.").format(clauses=tr("a line has {words}").format(words="\u05d3"))):
        assert part in text
    assert said.lines_sentence([_line("")], other=[_line("\u05d0")]) == ""


def test_what_the_reader_typed_is_escaped_in_the_sentence():
    assert "<i>" not in said.simple_sentence("<i>\u05d0</i>") and "&lt;i&gt;" in said.simple_sentence("<i>\u05d0</i>")


# -- the search form -----------------------------------------------------------------------------------

def test_the_simple_form_asks_for_what_it_shows():
    form = SearchForm()
    assert form.ask() is None and form.missing() == tr("Write a word or a phrase to look for")
    form.simple.box.setText("\u05d0 \u05d1")
    form.simple.between.choose(2)
    form.simple.page.choose("first")
    asked = form.ask()
    assert (asked.query, asked.mode, asked.position, asked.between, asked.options) == (
        "\u05d0 \u05d1", "literal", "first_lines", 2, None)
    form.simple.kind.choose("regex")
    assert form.ask().mode == "Regex" and form.ask().between == 0 and form.simple._between.isHidden()
    form.simple.kind.choose("fuzzy")
    form.simple.box.setText("|\u05d0 \u05d1")
    assert (form.ask().query, form.ask().position) == ("\u05d0 \u05d1", "first_lines+line_start")
    form.simple.box.setText("|\u05d0 \u05d1|")                   # both marks: neither is dropped
    assert (form.ask().query, form.ask().position) == ("\u05d0 \u05d1", "first_lines+whole_line")
    assert tr("It is a whole line.") in form.ask().sentence and tr("It opens a line.") not in form.ask().sentence


def test_a_mark_in_the_simple_box_makes_it_a_search_of_lines():
    form = SearchForm()
    form.simple.box.setText("\u05d0 \u05d1| \u05d2")
    asked = form.ask()
    assert asked.query == "\u05d0 \u05d1| [|0] \u05d2" and asked.mode == "exact" and asked.options["responsa_mode"]
    assert list(map(tuple, asked.hits)) == [(0, 2, "end"), (1, 1, "any")]
    form.simple.kind.choose("variants")
    assert form.ask().options["variants"] is True
    form.simple.between.choose(1)
    assert "[1]" in form.ask().query and form.ask().hits == ()


def test_line_by_line_with_the_other_side_and_the_options():
    form = SearchForm()
    form.show_lines(True)
    assert form.missing() == tr("Enter at least one search line to run")
    form.lines.lines[0].box.setText("\u05d0")
    second = form.lines.add()
    second.box.setText("\u05d1 / \u05d2")
    second.gap.choose(1)
    second.place.choose("end")
    second.options.actions_by_key["prefix"].trigger()
    form.flex.setChecked(True)
    form.on_page.choose("start")
    asked = form.ask()
    assert asked.query == "\u05d0 [|1] #(\u05d1/\u05d2)|" and asked.position == "start"
    assert asked.options["flex_spacing"] and not asked.options["ja"] and asked.other is None
    assert asked.hits == ()                      # letters may be spaced: the whole match is marked
    form.set_other_on(True)
    form.other.lines[0].box.setText("\u05d3")
    form.widen.setChecked(True)
    asked = form.ask()
    assert [row.term for row in asked.other.rows] == ["\u05d3"] and asked.combine == "OR"
    assert asked.other_options["flex_spacing"] and asked.sentence == form.sentence()


def test_the_simple_search_has_its_other_side_too():
    form = SearchForm()
    form.simple.box.setText("\u05d0")
    form.set_other_on(True)
    form.other.lines[0].box.setText("\u05d1")
    assert form.other_side.isVisibleTo(form)
    assert form.ask().other.rows[0].term == "\u05d1"
    assert _plain(form.sentence()).startswith(tr("Pages that have {words}.").format(words="\u05d0"))
    assert "\u05d1" in form.sentence()


def test_a_line_taken_out_and_the_last_one_only_emptied():
    form = SearchForm()
    form.show_lines(True)
    second = form.lines.add()
    second.gap.choose(3)
    second.box.setText("\u05d1")
    form.lines.remove(form.lines.lines[0])
    assert form.lines.lines == [second] and second.gap.isHidden() and not second.first.isHidden()
    assert not second.away.isEnabled()
    form.lines.remove(second)
    assert form.lines.lines == [second] and second.box.text() == ""


def test_a_session_kept_by_the_old_form_opens_in_the_new_one():
    old = {"rows": [{"boxes": ["\u05d0", "\u05d1"], "mods": {"plene": True}, "start": True, "end": False, "gap": 13},
                    {"boxes": ["\u05d2"], "mods": {}, "start": True, "end": True, "gap": 0}],
           "global_opts": {"variants": True, "bidirectional": True}, "page_pos_idx": 2, "mode_idx": 0, "single_text": ""}
    form = SearchForm()
    form.from_state(old)
    asked = form.ask()
    assert form.by_lines() and asked.query == "|%(\u05d0/\u05d1) [|13] |\u05d2|" and asked.position == "end"
    assert asked.options["variants"] and asked.options["bidirectional"]
    old_simple = {**old, "mode_idx": 3, "single_text": "\u05d3"}
    form.from_state(old_simple)
    assert not form.by_lines() and form.ask().mode == "fuzzy" and form.ask().position == "last_lines"


@pytest.mark.parametrize("boxes, mods, term", [
    (["ברוך אתה"], {"prefix": True}, "#ברוך אתה"),
    (["ברוך אתה"], {"suffix": True, "plene": True}, "%ברוך אתה#"),
    (["ברוך אתה"], {"wildcard_prefix": True, "wildcard_suffix": True}, "*ברוך אתה*"),
    (["ברוך אתה"], {"negation": True, "prefix": True}, "-ברוך אתה"),
    (["ברוך אתה", "שלום"], {}, "(ברוך אתה/שלום)"),
    (["ברוך אתה", "שלום"], {"prefix": True, "wildcard_prefix": True}, "#(ברוך אתה/שלום)"),
    (["ברוך"], {"prefix": True}, "#ברוך"),
])
def test_a_line_kept_by_the_old_form_finds_what_it_found(boxes, mods, term):
    """Its options stood on a box, and a box could hold several words; now they stand on each word."""
    old = {"rows": [{"boxes": boxes, "mods": mods, "start": False, "end": False, "gap": 0}], "global_opts": {}, "page_pos_idx": 0,
           "mode_idx": 0, "single_text": ""}
    form = SearchForm()
    form.from_state(old)
    form.other_from_state(old)
    form.set_other_on(True)
    asked = form.ask()
    assert asked.query == term and [row.term for row in asked.other.rows] == [term]
    again = SearchForm()                            # and it is kept as a line of this form after that
    again.from_state(form.to_state())
    again.other_from_state(form.other_to_state())
    again.set_other_on(True)
    assert again.ask() == asked


@pytest.mark.parametrize("typed", ["|/|", "|"])
def test_signs_alone_are_nothing_to_search(typed):
    form = SearchForm()
    form.simple.box.setText(typed)
    form.set_other_on(True)
    assert form.ask() is None


def test_what_is_kept_comes_back_and_what_cannot_be_read_does_not_stop_it():
    form = SearchForm()
    form.simple.box.setText("\u05d0")
    form.simple.kind.choose("variants")
    form.simple.between.choose(4)
    form.simple.page.choose("last")
    form.show_lines(True)
    form.lines.lines[0].box.setText("\u05d1")
    form.lines.lines[0].place.choose("whole")
    form.on_page.choose("start")
    again = SearchForm()
    again.from_state(form.to_state())
    assert again.to_state() == form.to_state() and again.by_lines() and again.ask() == form.ask()
    again.show_lines(False)
    assert again.ask().position == "last_lines" and again.ask().between == 4
    for broken in (None, [], {"rows": "x", "mode_idx": "y", "page_pos_idx": 9, "between": -1, "global_opts": 3}):
        again.from_state(broken)
    assert again.ask() is None


def test_clearing_leaves_the_form_that_is_open():
    form = SearchForm()
    form.show_lines(True)
    form.lines.lines[0].box.setText("\u05d0")
    form.set_other_on(True)
    form.variants.setChecked(True)
    form.clear()
    assert form.by_lines() and form.is_empty() and not form.other_on() and not form.variants.isChecked()


def test_the_options_of_a_line_show_what_was_chosen():
    form = SearchForm()
    options = form.lines.lines[0].options
    assert options.text().startswith(tr("Options"))
    options.actions_by_key["prefix"].trigger()
    options.actions_by_key["suffix"].trigger()
    assert options.text().startswith(f"{tr('Prefixes')}, {tr('Suffixes')}")


# -- the missing words ----------------------------------------------------------------------------------

PAGE = "\n".join(["\u05d0\u05d1\u05d2 [", "", "\u05d3\u05d4\u05d5 [", "\u05d6\u05d7\u05d8 [", "\u05d9\u05db\u05dc"])


def test_the_page_read_for_its_lines_and_its_tears():
    assert [n for n, _words in page_lines(PAGE)] == [1, 3, 4, 5]
    assert torn_sides(PAGE) == ["left"] and torn_sides("\u05d0] \u05d1\n\u05d2] \u05d3") == ["right"] and torn_sides("") == ["left"]
    assert [other_page(1, 2), other_page(2, 2), other_page(3, 3), other_page(0, 2)] == [2, 1, None, None]


def test_height_only_where_the_reader_saw_the_edge():
    assert height("left", 2, 5, []) == {} and height("left", 2, 5, ["first", "last"]) == {"from_top": 2, "from_end": 2}
    assert height("top", 2, 5, ["first"]) == {"from_end": 0} and height("bottom", 0, 5, ["last"]) == {"from_top": 0}


def _fill(read=None):
    form = FillForm(read or (lambda page, done: done("")))
    form.show_page(1, 2, PAGE)
    return form


def test_words_beside_a_line_are_asked_for_beside_it():
    form = _fill()
    assert form.sides == ["left"] and form.ask() is None and form.missing()
    form.boxes[(1, "left", 1)].setText("\u05de\u05e0")
    form.toggle_side("bottom")
    form.boxes[(1, "bottom", 0)].setText("\u05e1")
    asked = form.ask()
    assert [(p["side"], p["line"], p["words"], p["back"]) for p in asked.places] == [
        ("left", 1, "\u05de\u05e0", False), ("below", 4, "\u05e1", False)]
    assert asked.fill == {"variants": False, "prefixes": False, "suffixes": False, "gap": 0}
    form.options["gap"].setChecked(True)
    form.edge_ticks["last"].setChecked(True)
    asked = form.ask()
    assert asked.fill["gap"] == 3 and asked.places[0]["from_end"] == 2 and asked.places[1]["from_top"] == 0
    assert tr("the page's last line is on the fragment") in asked.sentence


def test_the_form_says_what_the_search_leaves_out():
    form = FillForm(lambda page, done: done(""))
    form.show_page(1, 2, "\n".join(["\u05d0\u05d1"] * (MAX_PLACES + 1)))
    boxes = [form.boxes[(1, "left", n)] for n in range(MAX_PLACES + 1)]
    boxes[0].setText(" ".join(["\u05d2\u05d3"] * MAX_WORDS))
    assert form.limits.isHidden()
    boxes[0].setText(" ".join(["\u05d2\u05d3"] * (MAX_WORDS + 1)))
    assert not form.limits.isHidden() and form.limits.text() == tr(WORDS_LIMIT).format(n=MAX_WORDS)
    boxes[0].setText("\u05d2")
    for box in boxes[1:]:
        assert form.limits.isHidden()
        box.setText("\u05d2")
    assert not form.limits.isHidden() and form.limits.text() == tr(PLACES_LIMIT).format(n=MAX_PLACES)
    form.toggle_side("right")
    form.toggle_side("left")                        # a side that was taken off is not searched
    assert form.limits.isHidden()


def test_with_no_transcription_the_boxes_take_the_whole_width():
    """Half of the form stood empty, where the fragment's lines would have been."""
    form = FillForm(lambda page, done: done(""))
    form.resize(900, 600)
    form.show()

    def widths():
        for _ in range(4):
            _app.processEvents()
        room = form.boxes[(1, "left", 0)].parentWidget().width()
        return [form.boxes[(1, side, 0)].width() / room for side in ("right", "left") if side in form.sides]
    form.show_page(1, 2, "")
    assert widths()[0] > 0.9
    form.toggle_side("right")                       # the two sides, each under its name
    both = widths()                                 # together: a narrow window's margins weigh more
    assert sum(both) > 0.85 and abs(both[0] - both[1]) < 0.02
    names = [label.full_text for label in form.findChildren(ElidingLabel)]
    assert tr("Right side") in names and tr("Left side") in names
    form.show_page(1, 2, PAGE)                      # with lines, they stand between the boxes
    assert max(widths()) < 0.4
    form.hide()


def test_it_is_torn_somewhere_and_nothing_typed_is_lost():
    form = _fill()
    form.toggle_side("left")
    assert form.sides == ["left"] and form.buttons["left"].isChecked()
    form.boxes[(1, "left", 0)].setText("\u05d0")
    form.toggle_side("right")
    form.toggle_side("left")
    assert form.sides == ["right"] and form.is_empty()
    form.toggle_side("left")
    assert form.boxes[(1, "left", 0)].text() == "\u05d0"
    form.show_page(2, 2, "\u05e2")
    assert form.is_empty()
    form.show_page(1, 2, PAGE)
    assert not form.is_empty()
    form.new_fragment()
    assert form.is_empty()


def test_the_other_side_is_read_once_and_seen_from_behind():
    waiting = []
    form = _fill(lambda page, done: waiting.append((page, done)))
    form.other_tick.setChecked(True)
    assert [page for page, _done in waiting] == [2]
    waiting.pop()[1]("\u05e6\u05e7\n\u05e8\u05e9")
    form.boxes[(2, "right", 1)].setText("\u05ea")
    place, = form.ask().places
    assert (place["side"], place["line"], place["back"]) == ("right", 1, True)
    assert tr("on the other side of the leaf, ").strip(" ,") in form.sentence()


@pytest.mark.parametrize("ticked", [False, True])
def test_more_pages_than_were_known_give_the_other_side(ticked):
    """The images are known after the text, and may be more than the pages it has: nothing else moves."""
    read = []
    form = FillForm(lambda page, done: read.append(page))
    form.other_tick.setChecked(ticked)
    form.show_page(1, 1, PAGE)
    box = form.boxes[(1, "left", 0)]
    box.setText("\u05d0\u05d1")
    box.setCursorPosition(1)
    assert not form.other_tick.isEnabled() and read == []
    form.show_page(1, 2, PAGE)
    assert form.other_tick.isEnabled() and read == ([2] if ticked else [])
    assert form.boxes[(1, "left", 0)].text() == "\u05d0\u05d1"
    assert ticked or (form.boxes[(1, "left", 0)] is box and box.cursorPosition() == 1)


def test_a_kept_search_waits_for_the_other_sides_lines():
    kept = _fill(lambda page, done: done("\u05e6\u05e7"))
    kept.other_tick.setChecked(True)
    kept.boxes[(2, "right", 0)].setText("\u05ea")
    kept.boxes[(1, "left", 0)].setText("\u05d0")
    kept.options["prefixes"].setChecked(True)
    waiting, again = [], []
    form = FillForm(lambda page, done: waiting.append(done))
    form.from_state(kept.to_state())
    form.show_page(1, 2, PAGE)
    form.ready.connect(lambda: again.append(form.ask()))
    assert form.ask() is None and form.waiting()
    waiting[-1]("\u05e6\u05e7")
    assert again == [kept.ask()] and not form.waiting()


def test_a_late_answer_is_not_another_pages():
    waiting = []
    form = _fill(lambda page, done: waiting.append(done))
    form.other_tick.setChecked(True)
    form.show_page(2, 2, "\u05e2")
    waiting[0]("\u05e6\u05e7")
    assert form._other_text is None
    waiting[-1](PAGE)
    assert form._other_text == PAGE


# The same page in two versions: the second breaks its lines elsewhere, has a heading, and points on its words.
V08 = "אחת שתים שלש [\nארבע חמש שש [\nשבע שמנה תשע\nעשר עשרים"
EDITED = "דף ראשון\nאַחַת שתים שלש ארבע\nחמש שש שבע שמנה\nתשע עשר עשרים"


def test_a_versions_lines_are_told_by_their_words():
    old, new = own_lines(V08), own_lines(EDITED)
    assert places_of_lines(old, new, "left") == [1, 2, 3, 3]        # where a line's last words are
    assert places_of_lines(old, new, "right") == [1, 1, 2, 3]       # and its first
    assert places_of_lines(new, old, "left") == [0, 1, 2, 3]
    assert places_of_lines(["אבג", "דהו"], ["זחט"], "left") == [0, 0] and places_of_lines(old, [], "left") == [0] * 4


def test_words_typed_go_with_their_line_to_another_version_and_back():
    form = FillForm(lambda page, done: done(""))
    form.show_page(1, 2, V08)
    form.toggle_side("right")
    form.boxes[(1, "left", 1)].setText("א")
    form.boxes[(1, "right", 2)].setText("ב")
    form.show_page(1, 2, EDITED, "A. Scholar")
    assert form.words() == {"left": {2: "א"}, "right": {2: "ב"}}
    assert form.boxes[(1, "left", 2)].text() == "א" and [p["line"] for p in form.places()] == [2, 2]
    form.show_page(1, 2, V08)
    assert form.words() == {"left": {1: "א"}, "right": {2: "ב"}}


def test_two_lines_that_are_one_elsewhere_lose_no_words():
    form = FillForm(lambda page, done: done(""))
    form.show_page(1, 2, V08)
    for line, said in enumerate("אבגד"):
        form.boxes[(1, "left", line)].setText(said)
    form.show_page(1, 2, "אחת שתים שלש ארבע חמש שש\nשבע שמנה תשע עשר עשרים", "A. Scholar")
    assert form.words() == {"left": {0: "א", 1: "ב ג ד"}}
    form.show_page(1, 2, V08)
    assert form.words() == {"left": dict(enumerate("אבגד"))}


def test_a_page_whose_lines_come_with_its_edition_keeps_what_was_typed():
    form = FillForm(lambda page, done: done(""))
    form.show_page(1, 2, "")
    form.boxes[(1, "left", 1)].setText("א")
    form.boxes[(1, "left", 7)].setText("ב")
    form.show_page(1, 2, EDITED, "A. Scholar")
    assert form.words() == {"left": {1: "א", 3: "ב"}}


def test_kept_words_open_beside_the_lines_they_were_typed_at():
    """A page opens on its machine reading until its editions are read."""
    kept = FillForm(lambda page, done: done(EDITED, "A. Scholar"))
    kept.show_page(1, 2, EDITED, "A. Scholar")
    kept.other_tick.setChecked(True)
    kept.boxes[(1, "left", 2)].setText("א")
    kept.boxes[(2, "right", 3)].setText("ב")
    form = FillForm(lambda page, done: done(V08, "MiDRASH-v0.8"))
    form.from_state(kept.to_state())
    form.show_page(1, 2, V08)
    assert form.words() == {"left": {2: "א"}} and form.words(back=True) == {"right": {2: "ב"}}
    form.show_page(1, 2, EDITED, "A. Scholar")
    assert form.words() == {"left": {2: "א"}}


def test_everything_typed_is_kept_and_not_the_page_on_show_alone():
    """Also what is at a side that was taken off, and on every other page of the fragment."""
    import json
    texts = {1: V08, 2: "א", 3: V08, 4: EDITED}
    kept = FillForm(lambda page, done: done(texts[page]))
    kept.show_page(1, 4, V08)
    kept.boxes[(1, "left", 1)].setText("אחד")
    kept.edge_ticks["first"].setChecked(True)
    kept.toggle_side("top")
    kept.boxes[(1, "top", 2)].setText("מעל")
    kept.show_page(4, 4, EDITED, "A. Scholar")
    kept.toggle_side("right")
    kept.boxes[(4, "right", 2)].setText("ארבע")
    kept.toggle_side("right")
    kept.show_page(3, 4, V08)
    kept.boxes[(3, "left", 0)].setText("שלש")

    form = FillForm(lambda page, done: done(texts[page]))
    form.from_state(json.loads(json.dumps(kept.to_state())))
    form.show_page(3, 4, V08)
    assert form.words() == {"left": {0: "שלש"}}
    form.show_page(1, 4, V08)
    assert form.words() == {"left": {1: "אחד"}, "top": {2: "מעל"}} and form.on_it() == ["first"]
    form.toggle_side("right")
    form.show_page(4, 4, V08)                       # in another version than it was typed beside
    assert form.words() == {"right": {1: "ארבע"}}
    assert form.to_state()["pages"] == kept.to_state()["pages"]


def test_the_reader_stays_in_the_line_when_an_edition_comes():
    form = FillForm(lambda page, done: done(""))
    form.show_page(1, 2, V08)
    form.show()
    form.activateWindow()
    for _ in range(4):
        _app.processEvents()
    box = form.boxes[(1, "left", 0)]
    box.setFocus()
    if not box.hasFocus():
        pytest.skip("no window has the focus here")
    form.show_page(1, 2, EDITED, "A. Scholar")
    assert form.boxes[(1, "left", 1)].hasFocus()
    form.hide()


def test_ways_to_ask_for_less_when_no_page_has_the_words():
    form = _fill()
    form.boxes[(1, "left", 0)].setText("|\u05d0[")
    form.edge_ticks["first"].setChecked(True)
    text, ways = form.none_found()
    assert text == tr("No page has the words exactly as typed at this height.")
    assert [name for name, _way in ways] == [none_with_signs("|[")[1], tr("Search the whole page")]
    for _name, way in ways:
        way()
    assert form.boxes[(1, "left", 0)].text() == "\u05d0" and "from_top" not in form.ask().places[0]


def test_a_broken_kept_state_leaves_the_form_as_new():
    form = _fill()
    for broken in (None, [], {"sides": ["x"], "options": 3, "pages": 4},
                   {"pages": {"x": {}, "1": 5, "2": {"words": 6, "beside": 7},
                              "3": {"words": {"left": {"a": 1}, "y": {}, "right": 8}, "edges": ["z"]}}}):
        form.from_state(broken)
    assert form.is_empty() and form.sides == ["left"]


# -- what a result marks --------------------------------------------------------------------------------

def _found(text, pattern=None, snippet=""):
    return Candidate(sys_id="990000000000000000", page=1, shelfmark="T-S 1", title="", snippet=snippet,
                     full_text=text, uid="u", highlight_pattern=pattern)


def test_the_lines_of_a_result_are_those_with_the_words():
    text = "\n".join(f"\u05e9\u05d5\u05e8\u05d4 {n}" for n in range(30)) + "\n\u05d0\u05d1\u05d2 \u05d3\u05d4\n\u05e1\u05d5\u05e3"
    lines = marks.result_lines(_found(text, "\u05d0\u05d1\u05d2"))
    marked = [(line[0][a:b]) for line in lines if line for a, b in line[1]]
    assert marked == ["\u05d0\u05d1\u05d2"] and len(lines) <= 6
    assert marks.result_lines(_found("\u05d0\n\n\u05d1")) == [["\u05d0", []], ["\u05d1", []]]


def test_a_match_over_two_lines_marks_the_words_asked_for():
    text = "\u05d0\u05d0 \u05d1\u05d1\n\u05d2\u05d2 \u05d3\u05d3 \u05d4\u05d4"
    spans = marks.found_spans(text, _found(text, "\u05d1\u05d1\\n\u05d2\u05d2 \u05d3\u05d3 \u05d4\u05d4"),
                              [[0, 1, "end"], [1, 1, "end"]])
    assert [text[a:b] for a, b in spans] == ["\u05d1\u05d1", "\u05d4\u05d4"]


def test_the_words_at_the_tear_are_found_in_the_whole_page():
    text = "\u05d0\n\u05d1\u05d1 \u05d2\u05d2\n\n\u05d3"
    torn = {"lines": [["\u05d1\u05d1 \u05d2\u05d2", [[0, 2]]], ["\u05d3", []]]}
    assert [text[a:b] for a, b in marks.found_spans(text, _found(text), torn=torn)] == ["\u05d1\u05d1"]
    assert marks.result_lines(_found(text), torn=torn) == torn["lines"]


def test_text_from_a_manuscript_is_escaped_and_every_line_kept():
    tones = SimpleNamespace(hit_bg="#fff", hit_text="#000", muted_text="#999")
    assert "<script" not in marks.lines_html([["<script>", [[0, 3]]]], tones)
    html = marks.page_html("<b>\n\u05d0\u05d1\n\u05d2", [(0, 5)], tones)
    assert "&lt;b&gt;" in html and html.count("<br>") == 2 and html.count("<span") == html.count("</span>") == 2
