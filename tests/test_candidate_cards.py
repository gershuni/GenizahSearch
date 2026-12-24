# -*- coding: utf-8 -*-
"""One Joins Lab result (web/components/candidate_cards.py): the lines that matched, what is marked in them,
the actions, and the marks (Fits / Maybe / No) that every card of a manuscript shows alike."""
from __future__ import annotations

import inspect
import re

import pytest
from nicegui import ui

from shared.joins_lab import Candidate
from web.components import candidate_cards as cards
from web.components.candidate_cards import CardActions, MarkBook, fit_spans, found_reading, found_spans, marked_words, matched_lines
from web.pages.joins_sentence import hit_lines

PAGE = "one two\nthree four five\nsix seven eight\nnine ten\neleven"


def _cand(sys_id="990000010205171", **kw):
    given = dict(shelfmark="T-S 1.1", title="Haggadah", library_code="CUL", page=1)
    return Candidate(sys_id=sys_id, **{**given, **kw})


def _walk(el):
    for slot in el.slots.values():
        for child in slot.children:
            yield child
            yield from _walk(child)


def _draw(cand=None, actions=None, triage=None, draw=cards.candidate_card, book=None, **kw):
    book = book or MarkBook(triage if triage is not None else {})
    with ui.column() as root:
        draw(cand or _cand(), book=book, actions=actions or CardActions(),
             thumb_url="/api/x?page=0", browse_url="/browse?sys_id=1", **kw)
    return list(_walk(root))


def _marked(els, marker):
    return [el for el in els if marker in getattr(el, "_markers", [])]


def _click(el):
    handler = next(li for li in el._event_listeners.values() if li.type == "click").handler
    wants = [p for p in inspect.signature(handler).parameters.values() if p.default is p.empty]
    handler(*[None] * len(wants))       # as NiceGUI does: the event only for a handler that takes it


# ---- what is marked in the lines ------------------------------------------------------

def test_a_match_over_two_lines_marks_the_words_searched_for():
    """The engine's match runs from the first word to the last, so it holds the whole second line."""
    start, end = PAGE.index("four"), PAGE.index("eight") + len("eight")
    spans = marked_words(PAGE, start, end, [[0, 2, "end"], [1, 1, "end"]])
    assert [PAGE[a:b] for a, b in spans] == ["four five", "eight"]


# ---- and in the page whole (Compare) -----------------------------------------------------

def _found_in(text, spans):
    return [(text.count("\n", 0, a), text[a:b]) for a, b in spans]


def test_the_words_at_the_tear_are_found_again_in_the_page_whole():
    """By the lines the row shows, not by the words alone, which stand elsewhere on the page too."""
    from shared.torn_lines import shown_lines
    long = "aa " + "word " * 30 + "cc dd " + "word " * 30
    text = f"cc dd\n\naa\nbb aa\n{long}\nlast aa"
    at = text.index("cc dd word")
    marks = ((2, text.index("bb aa") + 3, text.index("bb aa") + 5), (3, at, at + 2), (3, at + 3, at + 5))
    lines = shown_lines(text, marks)
    assert any(line and line[0].startswith("…") and line[0].endswith("…") for line in lines)
    assert _found_in(text, fit_spans(text, lines)) == [(3, "aa"), (4, "cc dd")]
    assert fit_spans("another page\nof other words", lines) == [] == fit_spans(text, [])


def test_lines_left_out_between_two_do_not_lose_the_second():
    text = "aa\n1\n2\naa bb\n3"
    assert _found_in(text, fit_spans(text, [["aa", [[0, 2]]], ["1", []], None, ["aa bb", [[3, 5]]]])) == [
        (0, "aa"), (3, "bb")]


def test_compare_marks_every_place_of_a_search_for_words():
    """Where the words stand whole: a longer word that holds them is no match where one is."""
    text = "xaa bb\naa cc\ndd aa"
    assert _found_in(text, found_spans(text, _cand(highlight_pattern="aa", snippet="*aa* cc"))) == [(1, "aa"), (2, "aa")]
    assert found_spans(text, _cand()) == []
    fit = {"places": 1, "of": 1, "lines": [["aa cc", [[3, 5]]]]}
    assert _found_in(text, found_spans(text, _cand(highlight_pattern="aa"), fit=fit)) == [(1, "cc")]


def test_a_match_in_a_text_with_points_is_marked():
    """A newer reading is searched without its points and shown with them: its row carries the snippet both ways."""
    from shared.joins_lab import normalize_candidate
    text = "\u05d0\u05b8\u05d1 \u05d2\u05bc\u05b7\u05d3\n\u05d4\u05d5"
    row = {"display": {"id": "990001", "source": "MiDRASH-Dicta"}, "uid": "u", "full_text": text,
           "snippet": "\u05d0\u05d1 *\u05d2\u05d3* \u2016 \u05d4\u05d5", "highlight_pattern": "\u05d2\u05d3",
           "snippet_shown": "\u05d0\u05b8\u05d1 *\u05d2\u05bc\u05b7\u05d3* \u2016 \u05d4\u05d5"}
    cand = normalize_candidate(row)
    assert "<mark>\u05d2\u05bc\u05b7\u05d3</mark>" in matched_lines(cand)
    assert [text[a:b] for a, b in found_spans(text, cand)] == ["\u05d2\u05bc\u05b7\u05d3"]


def test_compare_shows_the_reading_the_words_were_found_in():
    """A page read twice: the site shows one reading, the search found the words in the other. The other is shown
    then, whole though the result kept only its beginning; else the one at hand stays."""
    shown, found = "aa x cc\nbb", "aa cc\nbb\nthe end"
    fit = {"places": 1, "of": 1, "lines": [["aa cc", [[0, 2]]]]}
    cand = _cand(uid="u1", full_text="aa cc\nb")
    assert found_reading(shown, cand, fit=fit, readings=lambda uid: [shown, found]) == (found, [(0, 2)])
    assert found_reading(shown, cand, fit=fit, readings=lambda uid: []) == ("aa cc\nb", [(0, 2)])
    assert found_reading(found, cand, fit=fit, readings=lambda uid: pytest.fail("not needed")) == (found, [(0, 2)])
    assert found_reading(shown, _cand(uid="u1"), fit=fit, readings=lambda uid: ["zz"]) == (shown, [])
    look_alike = _cand(uid="u1", full_text="a beginning")
    assert found_reading(shown, look_alike, readings=lambda uid: pytest.fail("nothing was searched for")) == (shown, [])


def test_compare_marks_of_a_match_over_two_lines_what_its_row_marks():
    match = "four five\nsix seven eight"
    cand = _cand(highlight_pattern=match.replace("\n", r"\s+"), snippet="")
    assert _found_in(PAGE, found_spans(PAGE, cand, [[0, 2, "end"], [1, 1, "end"]])) == [(1, "four five"), (2, "eight")]


@pytest.mark.parametrize("hits", [(), [[0, 2, "end"]], [[0, 1, "end"], [2, 1, "end"]]])
def test_without_a_sure_answer_the_whole_match_is_marked(hits):
    start, end = PAGE.index("four"), PAGE.index("eight") + len("eight")
    assert marked_words(PAGE, start, end, hits) == [(start, end)]


def test_a_middle_line_is_marked_where_its_words_were_asked_for():
    start, end = PAGE.index("five"), PAGE.index("ten") + 3
    spans = marked_words(PAGE, start, end, [[0, 1, "end"], [1, 1, "start"], [2, 1, "end"]])
    assert [PAGE[a:b] for a, b in spans] == ["five", "six", "ten"]


def _line(term, place="any", gap=0, **word):
    return {"words": [{"term": term, "mods": {}, "gap_to_next_word": 0, **word}],
            "line_start": place == "start", "line_end": place == "end", "gap_to_next_line": gap}


def test_hit_lines_counts_the_lines_between():
    state = {"search_type": "exact", "lines_state": [_line("a b", "end", gap=1), _line("c", "end")]}
    assert hit_lines(state) == [[0, 2, "end"], [2, 1, "end"]]


@pytest.mark.parametrize("change", [
    {"search_type": "fuzzy"}, {"search_type": "regex"}, {"flex_spacing": True}, {"bidirectional": True},
    {"lines_state": [_line("a")]},                                                # one line
    {"lines_state": [_line("a"), _line("b", mods={"negation": True})]},
    {"lines_state": [_line("a"), _line("b"), _line("c")]},                        # the middle one anywhere
    {"lines_state": [_line("a"), {**_line("b"), "words": [
        {"term": "b", "mods": {}, "gap_to_next_word": 2}, {"term": "c", "mods": {}}]}]},
])
def test_hit_lines_says_nothing_when_it_cannot_tell(change):
    state = {"search_type": "exact", "lines_state": [_line("a"), _line("b")]}
    assert hit_lines(state)
    assert hit_lines({**state, **change}) == []


def test_the_lines_around_the_match_and_no_more():
    text = "\n".join(f"line{i} word{i}" for i in range(20))
    shown = matched_lines(_cand(full_text=text, snippet="line9 word9\n*line10* word10\nline11"))
    assert shown.split("<br>") == ["line9 word9", "<mark>line10</mark> word10", "line11 word11", "line12 word12"]


def test_the_corpus_text_is_escaped():
    text = "<script>alert(1)</script>\nthree one\ntwo"
    shown = matched_lines(_cand(full_text=text, snippet="three *one*\ntwo"))
    assert "<script" not in shown and "&lt;script&gt;" in shown and "<mark>one</mark>" in shown
    assert re.findall(r"<(?!/?mark>|br>)", shown) == []


def test_no_text_no_lines():
    assert matched_lines(_cand()) == ""
    assert not _marked(_draw(draw=cards.candidate_row), "joins-row-lines")


# ---- the marks ------------------------------------------------------------------------

def test_a_mark_shows_on_every_card_of_its_manuscript():
    triage, changes = {}, []
    book = MarkBook(triage)
    actions = CardActions(on_triage_change=lambda sid, now: changes.append((sid, now)))
    first = _draw(_cand(page=1), actions, book=book)
    second = _draw(_cand(page=2), actions, book=book)
    other = _draw(_cand("990000020205171"), actions, book=book)
    _click(_marked(first, "joins-mark-yes")[0])
    assert triage == {"990000010205171": "yes"} and changes == [("990000010205171", "yes")]
    for els, on in ((first, True), (second, True), (other, False)):
        assert ("is-yes" in _marked(els, "joins-card")[0]._classes) is on
        assert ("is-on" in _marked(els, "joins-mark-yes")[0]._classes) is on


def test_one_mark_at_a_time_and_a_second_click_takes_it_off():
    triage = {}
    els = _draw(triage=triage)
    on = lambda: [k for k in cards.MARK_WORDS if "is-on" in _marked(els, f"joins-mark-{k}")[0]._classes]  # noqa: E731
    _click(_marked(els, "joins-mark-yes")[0])
    _click(_marked(els, "joins-mark-no")[0])
    assert triage == {"990000010205171": "no"} and on() == ["no"]
    _click(_marked(els, "joins-mark-no")[0])
    assert triage == {} and on() == []


def test_a_mark_set_elsewhere_shows_when_told():
    triage = {}
    book = MarkBook(triage)
    els = _draw(book=book)
    triage["990000010205171"] = "maybe"         # as the Compare window sets it
    book.show("990000010205171", triage)
    assert "is-maybe" in _marked(els, "joins-card")[0]._classes


# ---- the rest of a card ---------------------------------------------------------------

@pytest.mark.parametrize("draw", [cards.candidate_card, cards.candidate_row])
def test_the_image_and_the_button_open_compare_with_the_full_candidate(draw):
    seen = []
    cand = _cand(page=4)
    els = _draw(cand, CardActions(on_compare=seen.append), draw=draw)
    _click(next(el for el in els if "jl-card-image" in el._classes))
    _click(next(el for el in els if "jl-compare" in el._classes))
    assert seen == [cand, cand]


def test_an_action_left_out_has_no_button():
    icons = lambda els: {el._props.get("icon") for el in els if isinstance(el, ui.button)}  # noqa: E731
    assert icons(_draw()) == {"menu_book"}
    everything = CardActions(**{name: (lambda *a: None) for name in CardActions.__dataclass_fields__})
    assert icons(_draw(actions=everything)) == {"compare_arrows", "menu_book", "push_pin", "add_link", "extension"}


def test_selecting_a_card_says_which():
    seen = []
    els = _draw(actions=CardActions(on_card_select=lambda sid, on: seen.append((sid, on))))
    next(el for el in els if isinstance(el, ui.checkbox)).set_value(True)
    assert seen == [("990000010205171", True)]


def test_a_card_without_an_image_shows_a_pages_outline():
    book = MarkBook({})
    with ui.column() as root:
        cards.candidate_card(_cand(), book=book, actions=CardActions(), thumb_url=None, browse_url="/browse")
    els = list(_walk(root))
    assert any("no-image" in el._classes for el in els) and not any(el.tag == "img" for el in els)
