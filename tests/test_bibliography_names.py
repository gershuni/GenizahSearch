# -*- coding: utf-8 -*-
"""Names of the Friedberg list that lost letters, and articles it has by a Hebrew and an English name
(shared/bibliography_names.py, shared/manuscript_bibliography.py)."""
from __future__ import annotations

import csv
import re
import sqlite3

import pytest

from shared import bibliography_names
from shared.bibliography_names import HEADER, other, squeezed, whole
from shared.manuscript_bibliography import DISCUSSION, MENTIONED, TEXT, citation, publications

LOST = 'Chapters of "Sefer Hama?ranut" of R. Samuel ben ?ofni Gaon'
NAMED = {"article_author_heb": "ליבזון, גדעון", "article_author_eng": "Libson, Gideon", "running_title_heb": "תרביץ: רבעון למדעי היהדות",
         "running_title": "Tarbiz: A Quarterly for Jewish Studies", "title_year": "1930", "volume": "1986, 56", "journal_date": "1986",
         "article_name": LOST, "from_page": "61", "to_page": "108", "mention_page": "63, 90-91", "mention_type": "Mentioned"}
UNNAMED = {**NAMED, "article_name": None, "volume": None, "journal_date": None, "from_page": None, "to_page": None,
           "mention_page": "90-91", "mention_type": "Discussion", "transcription_type": "Full"}


@pytest.fixture
def names(monkeypatch, tmp_path):
    """A file of names of its own: ``names([listed, name, other], ...)``."""
    def write(*rows, header=HEADER):
        path = tmp_path / "names.csv"
        with open(path, "w", encoding="utf-8", newline="") as f:
            csv.writer(f).writerows([header, *rows])
        monkeypatch.setattr(bibliography_names, "_FILE", path)
        forget()
    def forget():
        bibliography_names._listed.cache_clear()
        bibliography_names._others.cache_clear()
    write()
    yield write
    monkeypatch.undo()
    forget()


def test_an_article_in_two_rows_one_by_name_and_one_by_its_pages_is_there_once(names):
    for rows in ([NAMED, UNNAMED], [UNNAMED, NAMED]):
        [one] = publications(rows)
        assert (one.kind, one.pages) == (TEXT, {MENTIONED: ["63, 90-91"], DISCUSSION: ["90-91"]})
        assert (one.year, one.volume, one.article) == ("1986", "56", LOST)
        assert citation(one, True, "עמ׳").endswith("56 (1986), עמ׳ 63, 90-91")


@pytest.mark.parametrize("change", [
    {"mention_page": "240"},                                                        # no page of the article
    {"mention_page": None},
    {"article_author_heb": "ליברמן, שאול", "article_author_eng": "Lieberman, Saul"},
    {"article_author_heb": None, "article_author_eng": None},                       # not said whose
    {"running_title_heb": "ציון", "running_title": "Zion"},
    {"volume": "1989, 58"},
    {"volume": "1989"},                                                             # of another year
    {"journal_date": "1989"},
    {"title_year": "1950"},
])
def test_a_row_that_is_not_surely_of_the_article_stays(names, change):
    assert len(publications([NAMED, {**UNNAMED, **change}])) == 2


BOOK = {**NAMED, "running_title_heb": None, "running_title": "Magical texts", "title_year": "1997", "volume": None, "journal_date": None}


@pytest.mark.parametrize("change, publications_there", [
    ({"title_year": "1994"}, 2),                    # another volume of the book, whose page it is
    ({"title_year": "1996"}, 1),                    # one book, by the year of its title page and by the year it came out
    ({"title_year": "1990-2005"}, 1),               # a volume of a work of many years
    ({"title_year": None}, 1),
])
def test_a_row_of_other_years_is_not_of_the_article(names, change, publications_there):
    unnamed = {**BOOK, "article_name": None, "from_page": None, "to_page": None, "mention_page": "90-91", **change}
    for rows in ([BOOK, unnamed], [unnamed, BOOK]):
        assert len(publications(rows)) == publications_there


def test_a_row_that_two_articles_have_the_page_of_stays(names):
    second = {**NAMED, "article_name": "Another article", "volume": None, "journal_date": None, "mention_page": "70"}
    assert len(publications([NAMED, second, UNNAMED])) == 3


def test_a_page_of_the_article_that_only_the_unnamed_row_has_is_added(names):
    [one] = publications([NAMED, {**UNNAMED, "mention_page": "100"}])
    assert one.all_pages() == ["63, 90-91", "100"]


def test_a_name_gets_its_letters_back(names):
    names([LOST, LOST.replace("?r", "zr").replace("?o", "Ho"), ""])
    assert whole(LOST) == 'Chapters of "Sefer Hamazranut" of R. Samuel ben Hofni Gaon'
    assert whole("Is this a question?") == "Is this a question?"
    assert (whole(None), whole("")) == (None, "")


def test_ktiv_s_line_gives_the_letters_to_a_name_that_is_not_in_the_file(names):
    line = 'ליבזון, גדעון, Chapters of "Sefer Hamazranut" of R. Samuel ben Hofni Gaon. תרביץ: רבעון למדעי היהדות, נו (תשמ"ז), א עמוד 63, 90-91'
    [one] = publications([NAMED], [line])
    assert one.article == 'Chapters of "Sefer Hamazranut" of R. Samuel ben Hofni Gaon'
    [one] = publications([{**NAMED, "article_name": "Whose Sefer Hamazranut?"}], [line.replace("Chapters of", "Whose")])
    assert one.article == "Whose Sefer Hamazranut?"


def test_an_article_is_shown_by_its_name_in_the_readers_language(names):
    english, hebrew = "Chapters of a book", "פרקים מספר"
    names([english, "", hebrew], [hebrew, "", english])
    row = {**NAMED, "article_name": english}
    [one] = publications([row], hebrew=True)
    assert (one.article, one.names) == (hebrew, [english])
    [one] = publications([row], hebrew=False)
    assert (one.article, one.names) == (english, [])
    [one] = publications([{**row, "article_name": hebrew}], hebrew=False)
    assert (one.article, one.names) == (english, [hebrew])


def test_an_article_in_two_rows_by_its_two_names_is_there_once(names):
    english, hebrew = "Chapters of a book", "פרקים מספר"
    names([english, "", hebrew], [hebrew, "", english])
    rows = [{**NAMED, "article_name": english, "mention_page": "70"}, {**NAMED, "article_name": hebrew, "mention_page": "80"}]
    [one] = publications(rows, hebrew=True)
    assert (one.article, one.names, one.all_pages()) == (hebrew, [english], ["70", "80"])


def test_without_the_file_names_are_as_the_list_has_them(names, monkeypatch, tmp_path):
    names([LOST, "x", "y"], header=["other", "columns", "here"])
    assert (whole(LOST), other(LOST)) == (LOST, "")
    monkeypatch.setattr(bibliography_names, "_FILE", tmp_path / "none.csv")
    bibliography_names._listed.cache_clear()
    assert whole(LOST) == LOST


def test_the_list_is_read_with_its_letters(names, tmp_path):
    from shared.fjms_service import FjmsService
    names([LOST, "Whole", ""], ["Moyen ?ge", "Moyen Âge", ""], ["Guill?n, F", "Guillén, F", ""])
    path = tmp_path / "fjms.db"
    with sqlite3.connect(path) as db:
        columns = ("AlmaId", "RunningTitle", "RunningTitleHeb", "TitleYear", "TitleAcronym", "TitleAcronymHeb", "MentionPage", "FromPage",
                   "ToPage", "Volume", "EVolume", "JournalDate", "MentionType", "TranscriptionType", "TranslationType", "ArticleName",
                   "ArticleAuthorEng", "ArticleAuthorHeb", "CatalogAcronym", "Comment", "NoteForDisplay", "CatalogEntry")
        db.execute(f"CREATE TABLE bibliography ({', '.join(columns)})")
        db.execute("INSERT INTO bibliography (AlmaId, RunningTitle, ArticleName, ArticleAuthorEng) VALUES ('99', 'Moyen ?ge', ?, 'Guill?n, F.')",
                   (LOST,))
    db.close()
    [row] = FjmsService(str(path)).get_bibliography("99")
    assert (row["running_title"], row["article_name"], row["article_author_eng"]) == ("Moyen Âge", "Whole", "Guillén, F.")


def test_the_file_itself():
    rows = bibliography_names._listed()
    assert len(rows) > 1000
    hebrew = re.compile("[\u05d0-\u05ea]")
    for listed, (name, other_name) in rows.items():
        assert listed == squeezed(listed) and (name or other_name) and name != listed
        # A name changes in the places of its "?" alone: what is left of it is there, in its order.
        assert not name or len(name) <= len(listed) + 4
        assert not other_name or bool(hebrew.search(listed)) != bool(hebrew.search(other_name)) or hebrew.search(listed)
    assert whole(LOST) == 'Chapters of "Sefer Hamazranut" of R. Samuel ben Hofni Gaon'
    assert other("A catalogue of the Genizah piyyutim from the Sassoon collection") == "רשימת פיוטי הגניזה באוסף ששון"
