# -*- coding: utf-8 -*-
"""A manuscript's two bibliographies as one list (shared/manuscript_bibliography.py)."""
from __future__ import annotations

import pytest

from shared.manuscript_bibliography import DISCUSSION, FRIEDBERG, KTIV, MENTIONED, TEXT, citation, publications

BOOK = {"article_author_heb": "אליצור, שולמית", "article_author_eng": "Elizur, Shulamit", "running_title_heb": "מפי פייטנים ושופכי שיח",
        "running_title": "From the Lips of Poets and Precentors", "title_year": 2004, "mention_type": "Mentioned", "mention_page": "88"}
LINE = "אליצור, שולמית, מפי פייטנים ושופכי שיח, ירושלים 2004, עמוד 88"


def test_a_book_mentioned_on_two_pages_is_one_publication():
    [one] = publications([BOOK, {**BOOK, "mention_type": "Discussion", "mention_page": "236"}])
    assert one.pages == {"Mentioned": ["88"], "Discussion": ["236"]}
    assert (one.kind, one.lists) == (DISCUSSION, [FRIEDBERG])


def test_the_same_book_in_both_lists_is_one_and_a_page_only_one_has_is_added():
    [one] = publications([BOOK], [LINE.replace("88", "260")])
    assert one.lists == [FRIEDBERG, KTIV]
    assert one.all_pages() == ["88", "260"]


def test_a_discussion_that_only_ktiv_tells_of_is_kept_with_its_page_there_once():
    [one] = publications([BOOK], [LINE + " (דיון)."])
    assert (one.kind, one.all_pages(), one.lists) == (DISCUSSION, ["88"], [FRIEDBERG, KTIV])
    [one] = publications([BOOK], [LINE + " (איזכור)."])
    assert (one.kind, one.pages) == (MENTIONED, {MENTIONED: ["88"]})


@pytest.mark.parametrize("line", [
    "פליישר, עזרא, מפי פייטנים ושופכי שיח, ירושלים 2004, עמוד 88",       # another author
    "אליצור, שולמית, קהלת מן המים, ירושלים 1994, עמוד 12",                  # another book
])
def test_what_is_not_surely_the_same_stays_alone(line):
    found = publications([BOOK], [line])
    assert sorted(one.lists for one in found) == [[FRIEDBERG], [KTIV]]


@pytest.mark.parametrize("one, other, count", [
    ("3", "4", 2), ("ב", "ג", 2), ("XVI", "1945, 16", 1), ("ב", "2", 1), ("2003, 23(=NS 8)", "XXIII", 1),
    ("2004", "", 1),            # the year of the book itself says no volume
    ("3", "", 2),               # which volume is not said, so its page is not put in the third
    ("1987\u201389", "3", 2),
])
def test_the_pages_of_two_volumes_are_not_put_together(one, other, count):
    found = publications([{**BOOK, "volume": one}, {**BOOK, "volume": other, "mention_page": "236"}])
    assert len(found) == count
    if count == 2:
        assert sorted((p.volume, *p.all_pages()) for p in found) == sorted([(one, "88"), (other, "236")])


def test_one_page_entered_twice_is_there_once_whatever_is_said_of_the_volume():
    [one] = publications([{**BOOK, "volume": "3"}, {**BOOK, "mention_type": "Index"}, {**BOOK, "volume": "3", "mention_page": "88 (index)"},
                          {**BOOK, "volume": "3", "mention_page": "88 (INDEX)"}])
    assert (one.volume, one.all_pages()) == ("3", ["88", "88 (index)"])


def test_pages_that_differ_only_in_their_marks_are_all_there():
    [one] = publications([{**BOOK, "mention_page": page} for page in ("1-2", "12", "1, 2", "1\u20132", "1 - 2")])
    assert one.all_pages() == ["1-2", "12", "1, 2"]


SOCIETY = {"article_author_heb": "גויטיין, שלמה דב", "article_author_eng": "Goitein, S. D.", "running_title_heb": "A Mediterranean society",
           "running_title": "A Mediterranean society", "title_year": "1967-1993", "mention_type": "Mentioned"}


def test_a_line_that_names_a_volume_goes_to_that_volume():
    rows = [{**SOCIETY, "volume": "1", "mention_page": "448"}, {**SOCIETY, "volume": "2", "mention_page": "17"}]
    first, second = "גויטיין, שלמה דב, A Mediterranean society, V. %s- %s. University of California Press (%s), עמוד %s", " (איזכור)."
    found = publications(rows, [first % (2, "The Community", 1971, "68") + second])
    assert sorted((p.volume, p.all_pages(), p.lists) for p in found) == [
        ("1", ["448"], [FRIEDBERG]), ("2", ["17", "68"], [FRIEDBERG, KTIV])]
    found = publications(rows, [first % (3, "The Family", 1978, "43") + second])
    assert [p.lists for p in found].count([KTIV]) == 1 and len(found) == 3


def test_a_line_that_lost_its_zeros_adds_no_wrong_page():
    [one] = publications([{**SOCIETY, "volume": "2", "mention_page": "402-3, 614"}],
                         ["גויטיין, שלמה דב, A Mediterranean society, V. 2- The Community (1971), עמוד 42-3, 614 (איזכור)."])
    assert (one.all_pages(), one.lists) == (["402-3, 614"], [FRIEDBERG, KTIV])


@pytest.mark.parametrize("year, page, joined", [
    ("2015", "260", False), ("2015", "88", True),       # another edition; and the same page, dated by a reprint
    ("תשע\"ו", "260", False), ("תשס\"ד", "260", True),
    ("215", "26", False), ("24", "26", True),           # the lines that lost their zeros
    ("2005", "260", True), ("2003-2006", "260", True), ("5", "260", True),
])
def test_the_pages_of_two_editions_are_not_put_together(year, page, joined):
    line = f"אליצור, שולמית, מפי פייטנים ושופכי שיח. ירושלים ({year}), עמוד {page} (איזכור)."
    found = publications([BOOK], [line])
    assert [one.lists for one in found] == ([[FRIEDBERG, KTIV]] if joined else [[FRIEDBERG], [KTIV]])
    if not joined:
        assert found[0].all_pages() == ["88"] and year in found[1].article


def test_a_number_of_a_note_is_not_the_same_page():
    found = publications([{**BOOK, "mention_page": "page 523 note 49; page 609 note 7"}],
                         ["אליצור, שולמית, מפי פייטנים ושופכי שיח. ירושלים (1988), עמוד pages 65 and 522 notes 86/7 (איזכור)."])
    assert [one.lists for one in found] == [[FRIEDBERG], [KTIV]]


def test_a_line_goes_to_the_edition_of_its_year_also_where_another_has_its_page():
    found = publications([BOOK, {**BOOK, "title_year": 2015, "mention_page": "9"}],
                         ["אליצור, שולמית, מפי פייטנים ושופכי שיח. ירושלים (2015), עמוד 88 (איזכור)."])
    assert [(one.year, one.all_pages(), one.lists) for one in found] == [
        ("2004", ["88"], [FRIEDBERG]), ("2015", ["9", "88"], [FRIEDBERG, KTIV])]


def test_the_year_a_journal_began_does_not_part_an_article_from_itself():
    row = {"article_author_heb": "בן-ששון, מנחם", "running_title_heb": "פעמים", "title_year": 1979, "mention_type": "Mentioned",
           "article_name": "קשרים בין-קהילתיים וארגון על-קהילתי במגרב", "mention_page": "5"}
    [one] = publications([row], ["בן-ששון, מנחם, קשרים בין-קהילתיים וארגון על-קהילתי במגרב. פעמים, 18 (תשמ\"ד)- עמוד 7 (איזכור)."])
    assert (one.all_pages(), one.lists) == (["5", "7"], [FRIEDBERG, KTIV])


TARBIZ = {"article_author_heb": "מורג, שלמה", "article_name": "מחקר הארמית הבבלית וכתבי-היד של הגניזה", "mention_type": "Mentioned",
          "running_title_heb": "תרביץ: רבעון למדעי היהדות", "running_title": "Tarbiz: A Quarterly for Jewish Studies",
          "title_year": "1930", "mention_page": "62"}
IN_KTIV = "מורג, שלמה, מחקר הארמית הבבלית וכתבי-היד של הגניזה. תרביץ: רבעון למדעי היהדות, {} עמוד 62 (דיון)."


@pytest.mark.parametrize("more,line,year,volume", [
    ({}, "", "", ""),                                                   # 1930 is when the journal began
    ({"volume": "1974, 43"}, "", "1974", "43"),
    ({"volume": "XXIV", "journal_date": "1954"}, "", "1954", "XXIV"),
    ({"journal_date": "1983"}, "", "1983", ""),
    ({"journal_date": "Jul.-Dec., 1994"}, "", "1994", "Jul.-Dec."),
    ({"volume": 'תש"ך, 29'}, "", "1959-1960", 'תש"ך, 29'),
    ({}, 'מב (תשל"ג), א-ב', "1972-1973", ""),
    ({}, "1975, 45", "1975", ""),
    ({}, "198", "1980", ""),                                            # the line lost its zeros; 1908 is before the journal
    ({}, "21", "", ""),                                                 # 2001, 2010, or a volume
    ({}, 'כרך מב (תשל"ג), חוברות (תקעז-תקעח)', "1972-1973", ""),        # the numbers of its issues are not a year
    ({"volume": "1974, 43"}, "1975, 43", "1974", "43"),
])
def test_an_articles_year_is_its_own_and_not_when_its_journal_began(more, line, year, volume):
    [one] = publications([{**TARBIZ, **more}], [IN_KTIV.format(line)] if line else [])
    assert (one.year, one.volume) == (year, volume)


def test_the_year_of_the_book_an_article_is_in_stays_where_nothing_else_is_known():
    row = {**TARBIZ, "running_title_heb": "מחקרי תלמוד", "running_title": "Mehqerei Talmud", "title_year": "1993"}
    assert [one.year for one in publications([row])] == ["1993"]
    assert [one.year for one in publications([{**row, "journal_date": "1990"}])] == ["1990"]
    assert [(one.year, one.volume) for one in publications([{**row, "volume": 'תשנ"ג'}])] == [("1993", 'תשנ"ג')]
    [book] = publications([{**BOOK, "volume": "2003, 2"}])
    assert (book.year, book.volume) == ("2004", "2003, 2")              # a book's year is its own already
    [journal] = publications([{**TARBIZ, "article_name": ""}])
    assert journal.year == ""


def test_two_articles_of_one_journal_are_two():
    row = {"article_author_heb": "פליישר, עזרא", "running_title_heb": "תרביץ", "volume": "מה", "mention_type": "Mentioned"}
    found = publications([{**row, "article_name": "עיונים בפיוטי יניי", "mention_page": "5"},
                          {**row, "article_name": "לקדמוניות הקדושה", "mention_page": "70"}])
    assert len(found) == 2


@pytest.mark.parametrize("one,other,count", [
    (("1917, 7", "482"), ("1919-1920, X", "356"), 2),       # an article's two parts
    (("1917, 7", "482"), ("1917, 71", "482-3"), 1),         # one article, its volume in two ways
    (("1962-3", "100"), ("1962, 53", "101"), 1),            # the years, and the volume of those years
    (("1917, 7", "482"), ("", "356"), 1),                   # no volume is said
])
def test_an_article_in_two_volumes_is_two_unless_its_pages_meet(one, other, count):
    row = {"article_author_eng": "Mann, Jacob", "article_name": "The Responsa of the Geonim", "running_title": "JQR",
           "mention_type": "Mentioned"}
    found = publications([{**row, "volume": volume, "mention_page": page} for volume, page in (one, other)])
    assert len(found) == count
    if count == 2:                              # neither's pages are cited in the other's volume
        assert {(p.year, p.volume, *p.all_pages()) for p in found} == {("1917", "7", "482"), ("1919-1920", "X", "356")}


@pytest.mark.parametrize("journal,page,count", [
    ("Studies in Medieval Philology", "330", 2),    # a reprint, with its own pages
    ("Shalem Annual", "12", 1),                     # one page: one article, its journal in two ways
    ("", "13", 1),                                  # no journal is said
])
def test_an_article_in_two_journals_is_two_unless_its_pages_meet(journal, page, count):
    row = {"article_author_eng": "Beit-Arie, Malachi", "article_name": "The Hebrew Book", "mention_type": "Mentioned"}
    found = publications([{**row, "running_title": "Shalem", "mention_page": "12"},
                          {**row, "running_title": journal, "mention_page": page}])
    assert len(found) == count
    if count == 2:
        assert {(p.title_en, *p.all_pages()) for p in found} == {("Shalem", "12"), (journal, page)}


@pytest.mark.parametrize("line,count", [
    ("Beit-Arie, M., The Hebrew Book, Studies in Medieval Philology, 1980, עמוד 330", 2),     # a reprint
    ("Beit-Arie, M., The Hebrew Book, Studies in Medieval Philology, 1980, p. 330", 2),
    ("Beit-Arie, M., The Hebrew Book, Studies in Medieval Philology, 1980, עמוד 12", 1),      # one page: one article
    ("Beit-Arie, M., The Hebrew Book, Shalem, 1980, עמוד 13", 1),                             # the same journal
    ("Beit-Arie, M., The Hebrew Book, 1980, כרך 1, עמוד 13", 1),                              # no journal is said
    ("Beit-Arie, M., The Hebrew Book, 1980, no. 436", 1),                                     # nor a page
])
def test_a_line_that_names_another_journal_is_not_put_in_the_article_unless_its_page_is_there(line, count):
    row = {"article_author_eng": "Beit-Arie, Malachi", "article_name": "The Hebrew Book", "mention_type": "Mentioned",
           "running_title": "Shalem", "mention_page": "12"}
    found = publications([row], [line])
    assert len(found) == count
    if count == 2:                              # the reprint is there as the line has it, and Shalem has its own page
        assert {(p.title_en, *p.all_pages()) for p in found if p.lists == [FRIEDBERG]} == {("Shalem", "12")}
        assert [p.article for p in found if p.lists == [KTIV]] == [line]


def test_those_that_print_the_text_come_first():
    found = publications([{**BOOK, "article_author_heb": "אבן"}, {**BOOK, "article_author_heb": "תשבי", "running_title_heb": "אחר",
                                                                  "running_title": "Other", "transcription_type": "Full"}])
    assert [one.kind for one in found] == [TEXT, MENTIONED]


def test_what_a_loading_left_in_the_remarks_is_not_shown():
    [one] = publications([{**BOOK, "comment": "Patch 20 Oct 2018_101218.xml rec-number:16258;"}])
    assert one.notes == []
    [one] = publications([{**BOOK, "comment": "זוהה בעזרת קטלוג; version_25Feb18 prod 28-06-18.xml rec-number:1420;"}])
    assert one.notes == ["זוהה בעזרת קטלוג"]


def test_an_address_is_a_link_unless_it_opens_for_one_library_alone():
    [one] = publications([{**BOOK, "comment": "notes:Pf;; urls: http://www.jstor.org/stable/23362077 ; http://x.org/a?accountid=9"}])
    assert (one.notes, one.addresses) == ([], ["http://www.jstor.org/stable/23362077"])


def test_a_line_to_copy_is_in_the_readers_language():
    [one] = publications([BOOK])
    assert citation(one, True, "עמ'") == "אליצור, שולמית, מפי פייטנים ושופכי שיח (2004), עמ' 88"
    assert citation(one, False, "p.") == "Elizur, Shulamit, From the Lips of Poets and Precentors (2004), p. 88"


def test_nothing_and_empty_rows():
    assert publications([], []) == []
    assert publications(None, ["", None]) == []
