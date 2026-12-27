# -*- coding: utf-8 -*-
"""What the Joins Lab says of line spacing and similar pages (shared/lab_measures.py), which the desktop's lab shows:
the same, word for word, as the website's (web/components/line_spacing.py), over the same measurements; how they are
read, in two goes; and what is taken of the reader's own measurement and kept with the session."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from shared import lab_measures
from shared.lab_measures import LabMeasures, Writing, read_writing
from shared.line_spacing import DIFFERENT_SPACING, NO_VERDICT, NOT_MEASURED, SIMILAR_SPACING, VERDICTS, SpacingMatch
from web.components import line_spacing

OWN = "990000000000000001"
SAME = str     # the words as they are, for a translator
LEAF, NEAR_LEAF, OTHER_LEAF = (8.0, 3.0, 100.0, 155.0, 20), (8.1, 3.0, 102.0, 156.0, 20), (5.0, 2.0, 60.0, 90.0, 18)
READ = {
    "near": Writing((8.2,), (NEAR_LEAF,)), "far": Writing((14.0,), (OTHER_LEAF,)), "mid": Writing((10.0, 10.4)),
    "none": Writing(), "own page": Writing((), (LEAF,)),
}
OWNS = {"measured": Writing((8.0, 8.4), (LEAF,)), "torn": Writing((8.0,)), "not measured": Writing(), "not known": None}


def _pair(own, by_hand=None, hide=False):
    """The same lab twice: the shared one, and the website's with its filters."""
    read = {**READ, **({OWN: own} if own is not None else {})}
    ours = LabMeasures(lambda: OWN)
    ours.take(read)
    ours.hide_different = hide
    web = line_spacing.LineSpacings({sys_id: {"line_spacings": list(w.spacings), "whole_pages": list(w.pages)}
                                     for sys_id, w in read.items()}, lambda: OWN)
    filters = web.keep_in({"hide_spacing": hide})
    if by_hand:
        assert ours.measured(by_hand)
        filters["own_spacing"] = [OWN, by_hand]
    return ours, web, filters


@pytest.fixture(autouse=True)
def on(monkeypatch):
    monkeypatch.setenv("IMAGE_SCALE_ENABLED", "1")
    monkeypatch.setattr(line_spacing, "ui", SimpleNamespace(on=lambda *_: None))
    monkeypatch.setattr(line_spacing, "tr", SAME)


@pytest.mark.parametrize("by_hand", [None, 8.6, 7.0])
@pytest.mark.parametrize("own", OWNS)
def test_every_result_stands_as_on_the_website(own, by_hand):
    ours, web, _filters = _pair(OWNS[own], by_hand)
    assert ours.by_hand == web.by_hand and (None if ours.own is None else list(ours.own)) == web.own
    for sys_id in (*READ, "unread"):
        match = ours.of(sys_id)
        assert match == web.of(sys_id), sys_id
        assert lab_measures.spacing_text(match, SAME) == line_spacing.spacing_text(match)
        assert lab_measures.spacing_cell(match, SAME) == line_spacing.spacing_cell(match)
        assert lab_measures.page_cell(match, SAME) == line_spacing.page_cell(match)
        assert ours.is_different(sys_id) is (match is not None and match.verdict == DIFFERENT_SPACING)


def test_the_words_of_each_verdict():
    def said(verdict, *mm):
        match = SpacingMatch(verdict, *mm)
        return [f(match, SAME).replace("\u00a0", " ") for f in (lab_measures.spacing_text, lab_measures.spacing_cell)]
    assert said(SIMILAR_SPACING, 7.9, 8.12) == ["Similar line spacing: 8.1 mm, yours 7.9", "Similar: 8.1 mm, yours 7.9"]
    assert said(DIFFERENT_SPACING, 7.9, 14) == ["Different line spacing: 14.0 mm, yours 7.9", "Different: 14.0 mm, yours 7.9"]
    assert said(NO_VERDICT, 7.9, 10) == ["Line spacing: 10.0 mm, yours 7.9", "10.0 mm, yours 7.9"]
    assert said(NOT_MEASURED) == ["Line spacing not measured", "—"]
    assert lab_measures.spacing_text(None, SAME) == ""


@pytest.mark.parametrize("by_hand", [None, 8.6])
@pytest.mark.parametrize("hide", [False, True])
@pytest.mark.parametrize("order", ["rank", "spacing", "book"])
@pytest.mark.parametrize("own", OWNS)
def test_the_same_is_said_over_the_results(own, order, hide, by_hand):
    ours, web, filters = _pair(OWNS[own], by_hand, hide)
    filters["order"] = order

    def count(chosen):
        return sum(not (chosen["hide_spacing"] and ours.is_different(sys_id)) for sys_id in READ)
    for ready in (False, True):
        theirs = web.notices(filters, ready=ready, failed=False, count=count)
        drawn = [] if web.draw_own not in theirs else [
            web._own_text(web.by_hand) if web.by_hand else line_spacing.OWN_NOT_MEASURED]
        mine = ours.notes(order, SAME, ready=ready, hidden=len(READ) - count(filters))
        assert ([ours.own_text(SAME)] if ours.own_text(SAME) else []) + mine == drawn + [
            said for said in theirs if isinstance(said, str)]


def test_its_words_are_translated():
    from shared.genizah_translations import TRANSLATIONS
    assert lab_measures.HIDE == line_spacing.HIDE
    words = {word for name, word in vars(lab_measures).items() if name.isupper() and isinstance(word, str) and word not in VERDICTS}
    words |= set(lab_measures.WORDS.values()) | {"{n} mm, yours {own}", "Similar", "Different", "Similar page"}
    assert len(words) > 10 and [word for word in words if word not in TRANSLATIONS] == []


# -- the reading ----------------------------------------------------------------------------------------------

def _page(spacing, lines=20, letters=3.0):
    return {"lines": lines, "written_height_cm": (spacing * (lines - 1) + letters) / 10, "letter_height_mm": letters,
            "flagged": 0, "written_width_cm": 10.0, "columns": 1, "page_width_cm": 14.0, "page_height_cm": 20.0}


@pytest.fixture
def reading(monkeypatch):
    """reading(rows): the goes of a reading of what *rows* has (FGP's), the lines' computed spacings in
    ``reading.computed``."""
    monkeypatch.setattr(lab_measures, "whole_pages", lambda rows: [])
    asked = []

    def read(rows, ids=None, stopped=lambda: False):
        service = Mock(get_line_pages_batch=lambda ids: rows)
        return list(read_writing(ids or rows, service, stopped))

    def computed(sys_id, **_services):
        asked.append(sys_id)
        return read.computed[sys_id]
    read.computed, read.asked = {}, asked
    monkeypatch.setattr(lab_measures, "computed_spacings", computed)
    monkeypatch.setattr(lab_measures, "_lines_and_photos", lambda: ("lines", "nli"))
    lab_measures._computed.cache_clear()
    yield read
    lab_measures._computed.cache_clear()


STEADY = [_page(8.0), _page(8.1)]


def _spacings(go):
    return {sys_id: writing.spacings for sys_id, writing in go.items()}


def test_what_fgp_measured_comes_first_and_the_computed_after_it(reading):
    reading.computed = {"b": ((9.0,), (9.1,)), "c": ()}
    first, then = reading({"own": STEADY, "a": STEADY, "b": [_page(5)], "c": []})
    assert _spacings(first) == {"own": (8.0, 8.1), "a": (8.0, 8.1)}
    assert _spacings(then) == {"b": (9.0, 9.1), "c": ()}
    assert reading.asked == ["b", "c"]


def test_the_fragment_is_computed_before_anything_is_said(reading):
    reading.computed = {"own": ((7.0,), (7.2,)), "b": ((9.0,), (9.1,))}
    first, then = reading({"own": [], "a": STEADY, "b": []})
    assert _spacings(first) == {"own": (7.0, 7.2), "a": (8.0, 8.1)} and set(then) == {"b"}


def test_only_the_first_ones_are_computed_and_the_others_are_asked_for_again(reading, monkeypatch):
    monkeypatch.setattr(lab_measures, "MOST_COMPUTED", 2)
    reading.computed = {name: ((9.0,), (9.1,)) for name in ("own", "a", "b", "c")}
    goes = reading({"own": [], "a": [], "b": [], "c": []})
    lab = LabMeasures(lambda: "own")
    for go in goes:
        lab.take(go)
    assert reading.asked == ["own", "a"]                        # the fragment is one of them
    assert lab.of("a").verdict == SIMILAR_SPACING and lab.of("b").verdict == NOT_MEASURED
    assert lab.unread(["a", "b", "c", "d"]) == ["b", "c", "d"]


def test_a_reading_that_is_stopped_says_no_more(reading):
    reading.computed = {"b": ((9.0,), (9.1,)), "c": ()}
    assert len(reading({"own": STEADY, "b": [], "c": []}, stopped=lambda: len(reading.asked) == 1)) == 1
    assert reading.asked == ["b"]


def test_without_the_lines_it_is_as_fgp_measured(reading, monkeypatch):
    rows = {"own": STEADY, "b": []}
    monkeypatch.setattr(lab_measures, "_lines_and_photos", lambda: None)
    [only] = reading(rows)
    assert _spacings(only) == {"own": (8.0, 8.1), "b": ()}
    monkeypatch.setattr(lab_measures, "_lines_and_photos", lambda: 1 / 0)
    assert reading(rows) == [only]


def test_lines_that_cannot_be_read_leave_the_rest_as_it_was(reading):
    reading.computed = {"b": ((9.0,), (9.1,))}                  # "c" raises
    _first, then = reading({"own": STEADY, "b": [], "c": [], "d": []})
    assert _spacings(then) == {"b": (9.0, 9.1), "c": (), "d": ()}


def test_measurements_that_cannot_be_read_are_not_none_measured(reading):
    assert reading(None, ids=["own", "a"]) == []
    lab = LabMeasures(lambda: "own")
    assert lab.own is None and lab.notes("spacing", SAME, ready=True, hidden=0) == [lab_measures.UNREAD]


# -- the reader's own measurement -----------------------------------------------------------------------------

def test_only_what_can_be_a_line_spacing_of_this_fragment_is_taken():
    lab = LabMeasures(lambda: OWN)
    lab.take({OWN: Writing()})
    for mm in (0, -3, 1, 40, 500, None, "8", True, float("nan"), float("inf")):
        assert not lab.measured(mm) and lab.own == (), mm
    assert not lab.measured(8.0, "990000000000000002") and lab.own == ()
    assert lab.measured(7.934, OWN) and lab.own == (7.93,)
    lab.forget_measured()
    assert lab.own == () and lab.own_text(SAME) == lab_measures.OWN_NOT_MEASURED


def test_it_stays_with_its_fragment():
    here = [OWN]
    lab = LabMeasures(lambda: here[0])
    lab.take({OWN: Writing(), "other": Writing()})
    lab.measured(8.0)
    here[0] = "other"
    assert lab.by_hand is None and lab.own == ()
    here[0] = OWN
    assert lab.by_hand == 8.0


def test_the_session_keeps_it_and_the_filter_and_takes_no_nonsense():
    lab = LabMeasures(lambda: OWN)
    lab.measured(8.0)
    lab.hide_different = True
    again = LabMeasures(lambda: OWN)
    again.from_state(lab.to_state())
    again.take({OWN: Writing()})
    assert again.to_state() == lab.to_state() and again.own == (8.0,)
    for kept in (None, [], [OWN], [OWN, 900], [OWN, "8"], [None, 8], ["", 8], "ab", {OWN: 8}, 5):
        again.from_state({"hide_spacing": 1, "own_spacing": kept})
        assert again.to_state() == {"hide_spacing": False, "own_spacing": None}, kept
