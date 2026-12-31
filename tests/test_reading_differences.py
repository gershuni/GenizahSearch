# -*- coding: utf-8 -*-
"""Where a page's automatic readings differ (shared/reading_differences.py). Made-up words only."""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from shared import reading_differences as rd

DICTA_TEXT = "אבגד הוזח טיכל חדש מנסע פצקר שתאב\nנשגט בקצו כלממ תפיר דחעס זמלה"
V08_TEXT = "אבגד הוזח טיכל מנסע פצקר נוסף שתאב\nנשגט בקצו כלמנ תפיר דחעס זמלה"
KRAKEN_TEXT = "אבגד הוזח טיכל מנסע פצקר נוסף שתאב\nנשגט בקצו כלטמ תפיר דחעס זמלה"
READINGS = {rd.DICTA: DICTA_TEXT, rd.V08: V08_TEXT}


def _marked(text, found):
    return [(text[w.start:w.end], w.missing) for w in found.words]


def test_a_word_no_other_reading_has_is_marked_and_so_is_the_space_of_a_missing_one():
    found = rd.differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT])
    assert (found.shown, found.names) == (rd.DICTA, (rd.V08, rd.KRAKEN))
    assert _marked(DICTA_TEXT, found) == [("חדש", False), (" ", True), ("כלממ", False)]
    space = found.words[1]
    assert DICTA_TEXT[:space.start].endswith("פצקר") and [o.text for o in space.others] == ["נוסף", "נוסף"]


@pytest.mark.parametrize("theirs, mine, said", [
    ("הוזח ו", "הוזח", [(" ", True, "ו")]),           # a short word more, after it and before it
    ("ו הוזח", "הוזח", [(" ", True, "ו")]),
    ("הוזח", "הוזח ו", [("ו", False, "")]),           # and one less
    ("הוזח", "ו הוזח", [("ו", False, "")]),
    ("הו זח", "הוזח", []),                            # the same letters, spaced otherwise
    ("הוזט", "הו זח", [("הו", False, "הוזט"), ("זח", False, "הוזט")]),
])
def test_a_word_all_have_is_not_marked_for_the_short_word_beside_it(theirs, mine, said):
    text, other = (f"אבגד {word} טיכל מנסע פצקר שתאב" for word in (mine, theirs))
    found = rd.differences(text, {rd.DICTA: text, rd.V08: other}, [other])
    assert [(text[w.start:w.end], w.missing, w.others[0].text) for w in found.words] == said


def test_a_word_one_other_reading_has_is_not_marked():
    kraken = KRAKEN_TEXT.replace("כלטמ", "כלממ").replace("טיכל", "טיכל חדש")
    assert _marked(DICTA_TEXT, rd.differences(DICTA_TEXT, READINGS, [kraken])) == [(" ", True)]


def test_brackets_points_and_final_forms_are_no_difference():
    text = DICTA_TEXT.replace("נשגט", "[נ]שגט.").replace("כלממ", "כלםם")
    readings = {rd.DICTA: text, rd.V08: DICTA_TEXT}
    assert rd.differences(text, readings, [DICTA_TEXT]).words == ()


def test_the_older_reading_on_show_is_compared_with_the_other_two():
    found = rd.differences(V08_TEXT, READINGS, [KRAKEN_TEXT])
    assert found.names == (rd.DICTA, rd.KRAKEN) and _marked(V08_TEXT, found) == [("כלמנ", False)]


def test_a_page_with_no_newer_reading_is_compared_with_kraken_alone():
    found = rd.differences(V08_TEXT, {rd.DICTA: "", rd.V08: V08_TEXT}, [KRAKEN_TEXT])
    assert found.names == (rd.KRAKEN,) and _marked(V08_TEXT, found) == [("כלמנ", False)]


@pytest.mark.parametrize("text, kraken", [
    ("אבגד הוזח", [KRAKEN_TEXT]),                         # an edition, a correction
    (DICTA_TEXT, []),                                     # no reading of Kraken's
    (DICTA_TEXT, [""]),
    (DICTA_TEXT, ["קצפע סנמל כיטח זוהד גבאת שרקצ\nפעסנ מלכי טחזו"]),     # another page's
])
def test_nothing_is_said_without_a_reading_of_the_same_writing(text, kraken):
    assert rd.differences(text, READINGS, kraken) is None


def test_the_nearest_of_krakens_readings_speaks_for_it():
    far = "\n".join(line[: len(line) // 2] for line in KRAKEN_TEXT.split("\n"))
    assert rd.differences(DICTA_TEXT, READINGS, [far, KRAKEN_TEXT]) == rd.differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT])


def test_a_line_another_reading_does_not_have_says_so():
    found = rd.differences(DICTA_TEXT, {rd.DICTA: DICTA_TEXT, rd.V08: V08_TEXT.split("\n")[1]}, [KRAKEN_TEXT])
    word = next(w for w in found.words if DICTA_TEXT[w.start:w.end] == "חדש")
    assert [o.state for o in word.others] == [rd.NO_LINE, rd.ABSENT]


# ---- the card ----

def test_the_card_has_a_row_for_each_different_reading():
    found = rd.differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT])
    added, missing, other = (rd.card_rows(found, w, DICTA_TEXT) for w in found.words)
    assert added == [((rd.DICTA,), rd.SAME, [("חדש", False)]), ((rd.V08, rd.KRAKEN), rd.ABSENT, [])]
    assert missing == [((rd.DICTA,), rd.ABSENT, []), ((rd.V08, rd.KRAKEN), rd.DIFFERS, [("נוסף", False)])]
    assert other == [((rd.DICTA,), rd.SAME, [("כלממ", False)]), ((rd.V08,), rd.DIFFERS, [("כלמ", False), ("נ", True)]),
                     ((rd.KRAKEN,), rd.DIFFERS, [("כל", False), ("ט", True), ("מ", False)])]


@pytest.mark.parametrize("text, shown", [("אבג", "אבד"), ("[א]ב.ג", "אבג"), ("א ב", "גד"), ("", "אב"), ("אב", "")])
def test_the_pieces_of_a_word_are_the_word(text, shown):
    assert "".join(piece for piece, _new in rd.letter_parts(text, shown)) == text


def test_the_letters_the_shown_word_does_not_have():
    assert rd.letter_parts("אבג", "אבד") == [("אב", False), ("ג", True)]
    assert rd.letter_parts("אבם", "אבמ") == [("אבם", False)]                 # a final form is the same letter


# ---- the switch and the page ----

@pytest.fixture
def service(monkeypatch):
    asked = []
    made = SimpleNamespace(asked=asked, available=True)
    made.is_available = lambda: made.available
    made.readings = lambda *page: asked.append(page) or [
        ("fgp", None, SimpleNamespace(origin="fgp", text=DICTA_TEXT)), ("nli", None, SimpleNamespace(origin="kraken", text=KRAKEN_TEXT))]
    monkeypatch.setattr(rd, "get_word_positions_service", lambda: made)
    monkeypatch.setenv("WORD_POSITIONS_ENABLED", "1")
    monkeypatch.delenv(rd.ENV_ENABLED, raising=False)
    return made


def test_a_page_is_compared_with_krakens_reading_and_not_with_the_editions_words(service):
    found = rd.page_differences("990", "IE1", 2, DICTA_TEXT, V08_TEXT, DICTA_TEXT)
    assert found == rd.differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT]) and service.asked == [("990", "IE1", 2)]
    alone = rd.page_differences("990", "IE1", 2, DICTA_TEXT, "", DICTA_TEXT, "Dicta")       # its page has no other
    assert (alone.shown, alone.names) == ("Dicta", (rd.KRAKEN,))


@pytest.mark.parametrize("name, value", [(rd.ENV_ENABLED, "0"), (rd.ENV_ENABLED, " Off "), ("WORD_POSITIONS_ENABLED", "0")])
def test_it_is_on_until_either_switch_is_off(service, monkeypatch, name, value):
    assert rd.reading_differences_enabled()
    monkeypatch.setenv(name, value)
    assert not rd.reading_differences_enabled()
    assert rd.page_differences("990", "IE1", 2, DICTA_TEXT, V08_TEXT, DICTA_TEXT) is None and service.asked == []


def test_nothing_without_the_file_or_for_another_text(service):
    assert rd.page_differences("990", "IE1", 2, "אבג", V08_TEXT, DICTA_TEXT) is None
    assert rd.page_differences("990", "IE1", 2, "", V08_TEXT, "") is None
    service.available = False
    assert rd.page_differences("990", "IE1", 2, DICTA_TEXT, V08_TEXT, DICTA_TEXT) is None and service.asked == []
