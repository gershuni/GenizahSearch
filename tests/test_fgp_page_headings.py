# -*- coding: utf-8 -*-
"""A whole manuscript's FGP transcription under page headings is shown page by page (shared/fgp_page_headings.py)."""
import pytest

from shared import fgp_page_headings as headings
from shared.edition_target import keep_target
from shared.fgp_service import choose_default_source, filter_sources_for_page

LETTERS = "אבגדהוזחטיכלמנסעפצקרשת"


def words(seed, n=40):
    """*n* made-up words that no other seed's page has."""
    return " ".join(LETTERS[seed] + LETTERS[i // 22] + LETTERS[i % 22] + "ם" for i in range(n))


PAGES = [words(n) for n in range(6)]
LABELS = ["1r", "1v", "2r", "2v", "3r", "3v"]
TEXT = "St. Petersburg\nליקוט מדרשים\n" + "\n".join(f"{label}\n^^\n{page}" for label, page in zip(LABELS, PAGES))


def source(content=TEXT, **more):
    return {"source": "fgp", "id": 1, "doc_relation": "Digital Edition", "content": content, "folio_label": "", **more}


def shown(page_text, *sources, page=9):
    return filter_sources_for_page(list(sources) or [source()], page, page_text=page_text)


@pytest.mark.parametrize("line", ["1r", "01v", "דף 2ב", "דף 2א:", "[3א]", "Fol. 4r", "עמ' 4ב", "12 א", "^3v"])
def test_a_page_heading_is_a_line_of_its_own(line):
    assert headings.sections(f"{line}\nא\n99r\nב")[0][0] in ("1r", "1v", "2v", "2r", "3r", "4r", "4v", "12r", "3v")


@pytest.mark.parametrize("text", ["", "1r\nטקסט", "1r\nא\n1r\nב", "1 אחר\n2 כתוב", "ראה דף 2ב ודף 3א\nשם"])
def test_a_text_without_two_different_headings_has_no_sections(text):
    assert headings.sections(text) == ()


def test_every_line_is_in_exactly_one_section():
    assert "\n".join(text for _label, text in headings.sections(TEXT)) == TEXT


def test_a_page_shows_its_part_alone():
    whole = source()
    [one] = shown(PAGES[2], whole)
    assert PAGES[2] in one["content"] and PAGES[1] not in one["content"] and PAGES[3] not in one["content"]
    assert one["folio_label"] == "2r"
    assert whole["content"] == TEXT, "the caller's source is left as it was"


def test_an_image_of_two_pages_shows_both():
    [one] = shown(PAGES[1] + " " + PAGES[2])
    assert one["folio_label"] == "1v, 2r" and PAGES[1] in one["content"] and PAGES[2] in one["content"]


def test_the_title_before_the_first_heading_goes_with_the_first_page():
    assert shown(PAGES[0])[0]["content"].startswith("St. Petersburg")


def test_a_section_of_a_few_words_is_not_lost():
    text = f"1r\n{PAGES[0]}\n1v\nחלק\n2r\n{PAGES[1]}"
    assert shown(PAGES[0], source(text))[0]["folio_label"] == "1r, 1v"


@pytest.mark.parametrize("page_text", ["", "אב גד", words(9)])
def test_a_page_that_cannot_be_placed_shows_the_text_whole(page_text):
    assert shown(page_text)[0]["content"] == TEXT


def test_a_text_of_one_image_is_not_cut():
    assert shown(PAGES[2], source(fgp_c_number="C5"))[0]["content"] == TEXT


def test_a_translation_goes_by_its_editions_headings():
    english = source("1r\nOne\n1v\nTwo\n2r\nThree", id=2, doc_relation="Digital Translation")
    edition, translation = shown(PAGES[2], source(), english)
    assert (edition["folio_label"], translation["content"]) == ("2r", "2r\nThree")


def test_a_page_part_is_weighed_against_its_page():
    decision = choose_default_source(shown(PAGES[2]), PAGES[2], lambda: "\n".join(PAGES))
    assert decision["eligible"] and decision["ratio"] > 0.9


def test_the_whole_text_does_not_open_on_an_image_without_writing():
    everything = "\n".join(PAGES)
    assert not choose_default_source(shown(""), "", lambda: everything)["eligible"]
    # the pages are nowhere else: this may be one of them that the machine could not read
    assert choose_default_source(shown(""), "", lambda: PAGES[0])["eligible"]


def test_an_edition_a_search_matched_stays_whole():
    """The hit is counted in the whole text (edition_target.resolve_mark)."""
    whole = source()
    [kept] = keep_target([whole], shown(PAGES[2], whole), "fgp:1")
    assert kept is whole


@pytest.mark.parametrize("one, two", [("דף 1 ע\"א", "דף 1 ע\"ב"), ("<<1 ע\"א>>", "<<1 ע\"ב:>>"), ("(1 ע״א)", "(1 ע׳׳ב)"),
                                      ("fol. 1 recto", "(fol.1, verso)")])
def test_the_sides_written_in_full_are_headings_too(one, two):
    assert [label for label, _text in headings.sections(f"{one}\nא ב\n{two}\nג ד")] == ["1r", "1v"]


@pytest.mark.parametrize("line", ["12", "עמ' 12", "1 עבד", "12 רע"])
def test_a_number_without_a_side_is_no_heading(line):
    assert headings.sections(f"{line}\nא\n2 ע\"א\nב") == ()
