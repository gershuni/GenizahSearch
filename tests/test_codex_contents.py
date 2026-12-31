# -*- coding: utf-8 -*-
"""A codex's table of contents and its works' own records (shared/codex_contents.py), on the library's own answers
for Ms. EVR II A 157 (``tests/fixtures/ktiv_codex``), which the catalogue also has as Yevr. II A 157/1."""
from __future__ import annotations

import re
import time
from pathlib import Path
from types import SimpleNamespace

import pytest
import requests

from shared import codex_contents, host_circuit_breaker, manuscript_info
from shared import nli_metadata_store as store
from shared import upstream_fetch
from shared.codex_contents import Contents, Line, matched, parse, works_of
from shared.metadata_manager import MetadataManager

CODEX, TWIN, PLAIN = "990000639330205171", "990053865470205171", "990012345670205171"
FILES = Path(__file__).with_name("fixtures") / "ktiv_codex"
RECORD, WORKS = ((FILES / name).read_text(encoding="utf-8") for name in ("record.xml", "works.xml"))
OF_WORKS = [f"9900006393{n}0205171" for n in range(4, 10)]
LETTER = "יוסף בן אהרן מלך תוגרמי: אגרת יוסף בן אהרן מלך תוגרמי אל חסדאי בן יצחק."


class Library:
    """NLI's records and its public catalogue, each with an answer of its own; ``asked`` counts them."""

    def __init__(self):
        self.record, self.works, self.asked = RECORD, WORKS, []

    def get(self, url, **_kw):
        catalogue = codex_contents.CATALOGUE_HOST in url
        self.asked.append("works" if catalogue else url.rsplit("/", 1)[-1])
        answer = self.works if catalogue else self.record
        if isinstance(answer, Exception):
            raise answer
        status, text = answer if isinstance(answer, tuple) else (200, answer)
        return SimpleNamespace(status_code=status, text=text, content=text.encode("utf-8"), headers={},
                               url=url, close=lambda: None)


@pytest.fixture
def library(monkeypatch):
    mine = Library()
    monkeypatch.setattr(MetadataManager, "_make_session", lambda _self: mine)
    from shared import puzzle_image_service
    monkeypatch.setattr(puzzle_image_service, "get_with_checked_redirects", lambda url, session, allowed, **kw: mine.get(url, **kw))
    MetadataManager._marc_fail_cache.clear()
    store._reset_for_tests()
    host_circuit_breaker._reset_for_tests()
    yield mine
    host_circuit_breaker._reset_for_tests()


@pytest.fixture
def records(library):
    return MetadataManager.__new__(MetadataManager)


# -- the lines -------------------------------------------------------------------------------------------

def test_the_table_is_read_from_the_record_that_is_fetched_anyway(records, library):
    lines = records.fetch_marc_data(CODEX)["contents"]
    assert lines[0] == "1) עמ' 1-:10 ילקוט מדרשים קדום." and len(lines) == 6 and library.asked == [CODEX]
    said = codex_contents.parsed(lines)
    assert [one.pages for one in said] == ["עמ' 1-10", "עמ' 10-18", "עמ' 19-34", "עמ' 35-40", "עמ' 40-45", "עמ' 45-52"]
    assert [said[0].name, said[3].name, said[5].name] == ["ילקוט מדרשים קדום.", "מדרש (קטע).", LETTER]


@pytest.mark.parametrize("line, name, pages", [
    ("2) דף 29א-34ב: מדרש תנחומא (קטעים).", "מדרש תנחומא (קטעים).", "דף 29א-34ב"),
    ("3) דף 1א- 5ב, 7א: פיוטים.", "פיוטים.", "דף 1א-5ב, 7א"),
    ("11- 12) דף 3: סליחות: לעשרת ימי תשובה.", "סליחות: לעשרת ימי תשובה.", "דף 3"),
    ("דפים 4- 8 קיצור הלכות.", "קיצור הלכות.", "דפים 4-8"),
    ("1) מחזור: 12 פיוטים, ב-3 חלקים.", "מחזור: 12 פיוטים, ב-3 חלקים.", ""),      # no leaves: nothing is moved
    ("1) דף אחד מתוך סידור.", "דף אחד מתוך סידור.", ""),
    ("4) דף 7ב: ", "", "דף 7ב"),
])
def test_a_line_is_its_work_and_its_leaves(line, name, pages):
    assert parse(line) == Line(name, pages)


def test_an_empty_line_is_no_line_and_points_are_kept_as_written():
    pointed = "\u05d1\u05bc\u05b0\u05e8\u05b5\u05d0\u05e9\u05c1\u05b4\u05d9\u05ea"         # not in the order that NFC gives
    assert parse(" ") is None and parse(None) is None and parse(f"1) דף 2: {pointed}").name == pointed


# -- the works -------------------------------------------------------------------------------------------

def test_every_work_of_the_codex_is_joined_to_its_line(records):
    works = works_of(WORKS, CODEX)
    assert sorted(one["sys_id"] for one in works) == OF_WORKS                    # not the codex, which is there too
    lines = codex_contents.parsed(records.fetch_marc_data(CODEX)["contents"])
    assert matched(lines, works) == OF_WORKS == matched(lines, works[::-1])


def test_a_works_record_is_read_whole():
    [letter] = [one for one in works_of(WORKS, CODEX) if one["sys_id"] == OF_WORKS[5]]
    assert (letter["date"], letter["languages"], letter["script"]) == (['מאה י"ב-י"ג.'], ["heb"], ["מזרחית"])
    assert letter["people"] == ["חסדאי בן יצחק בן עזרא ראש כלה (אליו)"]
    assert letter["subjects"] == ["Personal correspondence", "כוזרים"]                  # not what is said of every one of them
    assert len(letter["notes"]) == 2 and len(letter["bibliography"]) == 3 and letter["owner"] == ["אוסף פירקוביץ השני."]
    assert letter["links"] == [["For transcription of text", "http://maagarim.hebrew-academy.org.il/Pages/PMain.aspx?misyzira=830001"]]


def test_how_many_leaves_a_work_has_is_not_which():
    works = [{"sys_id": "1", "title": "נדה", "pages": "1 דף."}, {"sys_id": "2", "title": "אבות", "pages": "2 דף."},
             {"sys_id": "3", "title": "ישעיה", "pages": "דף 2א-2ב."}, {"sys_id": "4", "title": "תהלים", "pages": "דף 1"}]
    assert [number for _line, number in codex_contents.listed(Contents((), tuple(works)))] == ["4", "3", "1", "2"]
    assert codex_contents.matched([Line("משלי", "דף 2")], works[:2]) == [""]


def test_the_librarys_own_mark_is_not_a_note():
    marked = WORKS.replace("נושא נוסף: אגרות", "GNZ2.")
    assert not any(note.startswith("GNZ") for one in works_of(marked, CODEX) for note in one.get("notes", ()))


def test_only_a_web_address_is_a_link():
    unsafe = WORKS.replace("http://maagarim", "javascript:maagarim")
    assert not any(address.startswith("javascript") for one in works_of(unsafe, CODEX) for _name, address in one.get("links", ()))


def test_the_parts_of_a_subject_are_read_as_one():
    work = f"""<searchRetrieveResponse xmlns="http://www.loc.gov/zing/srw/"><numberOfRecords>1</numberOfRecords>
<record xmlns="http://www.loc.gov/MARC21/slim"><controlfield tag="001">{OF_WORKS[0]}</controlfield>
<datafield tag="630"><subfield code="a">Bible.</subfield><subfield code="p">Deuteronomy</subfield><subfield code="v">Commentaries</subfield>
<subfield code="9">lat</subfield></datafield><datafield tag="773"><subfield code="w">{CODEX}</subfield></datafield></record></searchRetrieveResponse>"""
    assert works_of(work, CODEX)[0]["subjects"] == ["Bible. Deuteronomy \u2013 Commentaries"]


def test_a_work_belongs_to_the_codex_it_names_itself():
    assert works_of(WORKS, PLAIN) is None                                        # an answer about another manuscript
    assert works_of(WORKS.replace(f'code="w">{CODEX}', f'code="w">{PLAIN}'), CODEX) == []
    assert works_of("<html/>", CODEX) is None


def _work(number, title, pages="", author=""):
    return {"sys_id": str(number), "title": title, "pages": pages, "author": author}


@pytest.mark.parametrize("lines, works, joined", [
    # the leaves are the same however they are written, and then the names need not be
    ([Line("הלכות", "דף 1א-1ב")], [_work(1, "Laws", "1א-ב דף.")], ["1"]),
    ([Line("הלכות", "דף 97-98"), Line("הלכות", "דף 3")], [_work(1, "Laws", "דף 3א-ב."), _work(2, "Laws", "דף 97א-98ב.")], ["2", "1"]),
    ([Line("הלכות", "דף 72-76")], [_work(1, "Laws", "5 דף (דפים 72-76).")], ["1"]),
    # it begins on the back of the line's first leaf: where the names are alike
    ([Line("שרוט אלדבאחה", "דף 121-126")], [_work(1, "שרוט אלדבאחה (קטע).", "דף 121ב-126ב.")], ["1"]),
    ([Line("פיוט", "דף 121-126")], [_work(1, "שרוט אלדבאחה (קטע).", "דף 121ב-126ב.")], [""]),
    ([Line("פיוט", "דף 3א")], [_work(1, "תפילה", "דף 3ב")], [""]),
    # two on one leaf: by the name
    ([Line("פיוט", "דף 3"), Line("תפילה", "דף 3")], [_work(1, "תפילה", "דף 3"), _work(2, "פיוט", "דף 3")], ["2", "1"]),
    # two on one leaf that no name tells apart: neither
    ([Line("פיוט", "דף 3"), Line("פיוט", "דף 3")], [_work(1, "פיוט", "דף 3"), _work(2, "פיוט", "דף 3")], ["", ""]),
    # one record on the leaf of two lines, named as neither
    ([Line("פיוט", "דף 3"), Line("תפילה", "דף 3")], [_work(1, "קטעים", "דף 3")], ["", ""]),
    # no leaves: the same name, with the author or without
    ([Line("משה בן מימון: משנה תורה")], [_work(1, "משנה תורה.", "", "משה בן מימון")], ["1"]),
    ([Line("משנה תורה, הלכות תשובה")], [_work(1, "משנה תורה.")], [""]),
    # the same name on other leaves is another work
    ([Line("פיוט", "דף 3")], [_work(1, "פיוט", "דף 9")], [""]),
    ([Line("פיוט", "דף 3")], [], [""]),
])
def test_a_line_is_joined_only_where_it_is_sure(lines, works, joined):
    assert matched(lines, works) == joined


# -- kept, and asked for -----------------------------------------------------------------------------------

def test_the_works_are_asked_for_once_and_kept(records, library):
    marc = records.fetch_marc_data(CODEX)
    before = codex_contents.kept(CODEX, marc)
    assert len(before.lines) == 6 and before.works == () and not before.whole
    now = codex_contents.ask(records, CODEX, marc)
    assert len(now.works) == 6 and now.whole and codex_contents.kept(CODEX, marc) == now
    codex_contents.ask(records, CODEX, marc)
    assert library.asked == [CODEX, "works"]


@pytest.mark.parametrize("answer", [requests.exceptions.Timeout("slow"), (503, "down"), (200, "not xml"), (200, "<html/>")])
def test_a_catalogue_that_does_not_answer_leaves_the_table(records, library, answer):
    library.works = answer
    marc = records.fetch_marc_data(CODEX)
    came = codex_contents.ask(records, CODEX, marc)
    assert len(came.lines) == 6 and came.works == () and store.metadata_store_get("works", CODEX) is None


def test_works_kept_long_ago_are_served_while_the_catalogue_is_down(records, library):
    marc = records.fetch_marc_data(CODEX)
    works = works_of(WORKS, CODEX)
    store.metadata_store_put("works", CODEX, 1, {"works": works, "asked": True}, now=time.time() - 2 * codex_contents.WORKS_TTL)
    library.works = requests.exceptions.ConnectionError("down")
    old = codex_contents.kept(CODEX, marc)
    assert list(old.works) == works and not old.whole
    assert list(codex_contents.ask(records, CODEX, marc).works) == works and library.asked == [CODEX, "works"]


def test_a_codex_with_no_record_for_its_works_is_not_asked_about_again(records, library):
    library.works = WORKS.replace('tag="773"', 'tag="774"')
    marc = records.fetch_marc_data(CODEX)
    assert codex_contents.ask(records, CODEX, marc).works == ()
    assert codex_contents.kept(CODEX, marc).whole


def test_a_manuscript_without_a_table_asks_nothing(records, library):
    assert codex_contents.kept(PLAIN, {"contents": []}) == Contents()
    assert codex_contents.ask(records, PLAIN, {"contents": []}) == Contents() and library.asked == []


def test_the_second_record_of_a_manuscript_has_the_table_of_the_first(records, library):
    assert not codex_contents.kept(TWIN, {"contents": []}).whole and library.asked == []
    came = codex_contents.ask(records, TWIN, {"contents": []})
    assert len(came.lines) == len(came.works) == 6 and library.asked == [CODEX, "works"]
    assert codex_contents.kept(TWIN, {"contents": []}) == came


SAYS_SO = "לתוכן וקישור לפריטים בקובץ ראה למטה."


def _keep(sys_id, notes=("of before", SAYS_SO), **more):
    """The record as an earlier version kept it, today: without its contents."""
    store.metadata_store_put("marc", sys_id, 1, {"notes": list(notes)}, **more)


def test_a_record_kept_before_the_table_was_read_is_used_and_only_the_table_asks_for_it_again(records, library):
    _keep(CODEX)
    assert records.fetch_marc_data(CODEX)["notes"][0] == "of before" and library.asked == []     # Browse, an export
    assert codex_contents.kept(CODEX, None) == Contents(whole=False) and library.asked == []     # the pane as it is drawn
    came = codex_contents.ask(records, CODEX, None)
    assert len(came.lines) == len(came.works) == 6 and came.whole and library.asked == [CODEX, "works"]
    assert codex_contents.kept(CODEX, None) == came == codex_contents.ask(records, CODEX, None)
    assert records.fetch_marc_data(CODEX)["contents"] == list(came.lines) and library.asked == [CODEX, "works"]


def test_a_record_kept_before_the_table_was_read_that_tells_of_none_is_never_asked_for_again(records, library):
    _keep(PLAIN, notes=["of before"])
    assert codex_contents.kept(PLAIN, None) == Contents() == codex_contents.ask(records, PLAIN, None) and library.asked == []
    assert not _info(PLAIN, records.fetch_marc_data(PLAIN)).ask_contents


def test_a_record_in_memory_tells_the_same_where_nothing_is_kept_on_disk(records, library):
    assert not _info(PLAIN, {"notes": ["of before"]}).ask_contents and _info(PLAIN, {"notes": [SAYS_SO]}).ask_contents
    assert codex_contents.lines_of({}) is None and codex_contents.lines_of({"contents": [], "notes": [SAYS_SO]}) == []
    assert codex_contents.ask(records, PLAIN, {"notes": ["of before"]}) == Contents() and library.asked == []


def test_works_without_a_table_are_asked_for_where_nothing_is_kept_on_disk(records, library, monkeypatch):
    monkeypatch.setattr(store, "metadata_store_get", lambda *_a, **_k: None)
    monkeypatch.setattr(store, "metadata_store_put", lambda *_a, **_k: None)
    marc = {"contents": [], "notes": [SAYS_SO]}
    assert _info(CODEX, marc).ask_contents
    came = codex_contents.ask(records, CODEX, marc)
    assert library.asked == ["works"] and list(_info(CODEX, marc, contents=came).works) == OF_WORKS


def test_the_note_is_on_the_librarys_own_record(records):
    assert SAYS_SO in records.fetch_marc_data(CODEX)["notes"] and codex_contents._SAYS_SO in SAYS_SO


def test_a_codex_without_a_table_has_its_works_for_one(records, library):
    library.record = re.sub(r'(?s)<datafield[^>]*tag="505".*?</datafield>', "", RECORD)
    marc = records.fetch_marc_data(CODEX)
    assert marc["contents"] == [] and _info(CODEX, marc).ask_contents
    came = codex_contents.ask(records, CODEX, {"contents": []})
    assert came.lines == () and len(came.works) == 6 and codex_contents.kept(CODEX, {"contents": []}) == came
    said = codex_contents.listed(came)
    assert [number for _line, number in said] == OF_WORKS and said[2][0] == Line("תנא דבי אליהו (סדר אליהו זוטא).", "19-34 עמ'")
    assert said[5][0].name == "יוסף בן אהרן מלך תוגרמי: אגרת יוסף בן אהרן מלך תוגרמי אל חסדאי בן יצחק."
    info = _info(CODEX, marc, contents=came)
    assert [one.href for one in info.contents] == [f"ktiv:{number}" for number in OF_WORKS] and list(info.works) == OF_WORKS


def test_a_library_that_does_not_answer_leaves_the_record_as_it_was_kept(records, library):
    _keep(CODEX)
    library.record = library.works = requests.exceptions.Timeout("slow")
    assert codex_contents.ask(records, CODEX, None) == Contents()
    assert records.fetch_marc_data(CODEX)["notes"][0] == "of before"
    codex_contents.ask(records, CODEX, None)
    assert library.asked.count(CODEX) == 1                                      # not at every opening


def test_where_only_the_catalogue_answers_the_works_stand_for_the_table_until_the_record_is_read(records, library):
    _keep(CODEX)
    library.record = requests.exceptions.Timeout("slow")
    came = codex_contents.ask(records, CODEX, None)
    assert came.lines == () and len(came.works) == 6 and not codex_contents.kept(CODEX, None).whole


def test_the_table_of_an_old_copy_is_shown_while_the_library_is_asked_and_when_it_is_down(records, library):
    lines = records.fetch_marc_data(CODEX)["contents"]
    store.metadata_store_put("marc", CODEX, 1, {"contents": lines}, now=time.time() - 90 * 24 * 60 * 60)
    library.record = library.works = requests.exceptions.Timeout("slow")
    old = codex_contents.kept(TWIN, {"contents": []})
    assert list(old.lines) == lines and not old.whole
    assert list(codex_contents.ask(records, TWIN, {"contents": []}).lines) == lines and library.asked == [CODEX, CODEX, "works"]


def test_the_catalogue_has_a_breaker_of_its_own_and_no_other_host_is_asked():
    url = codex_contents.CATALOGUE_URL
    assert host_circuit_breaker.breaker_for(url) is not None
    assert host_circuit_breaker.breaker_for(url) is not host_circuit_breaker.breaker_for("https://iiif.nli.org.il/x")
    for other in ("https://example.org/", f"https://{codex_contents.CATALOGUE_HOST}.example.org/", "https://iiif.nli.org.il/x"):
        with pytest.raises(upstream_fetch.UnsafeUpstreamURL):
            upstream_fetch.guarded_get(other, path="t", getter=lambda *_a, **_k: 1 / 0, only_host=codex_contents.CATALOGUE_HOST)
        assert not codex_contents._of_catalogue(other)
    assert codex_contents._of_catalogue(url) and not codex_contents._of_catalogue(url.replace("https", "http"))


# -- in what is gathered for the pane -------------------------------------------------------------------------

def _info(sys_id, marc, **more):
    empty = SimpleNamespace(is_available=lambda: False, get_folio_images=lambda _s: [], get_physical_metadata=lambda _s: None)
    return manuscript_info.gather(sys_id, fjms=empty, nli=empty, meta={"marc": marc}, hebrew=True, **more)


def test_the_info_has_the_works_in_order_and_under_ktiv(records):
    marc = records.fetch_marc_data(CODEX)
    first = _info(CODEX, marc)
    assert first.ask_contents and [one.href for one in first.contents] == [""] * 6
    info = _info(CODEX, marc, contents=codex_contents.ask(records, CODEX, marc))
    assert [one.href for one in info.contents] == [f"ktiv:{number}" for number in OF_WORKS]
    assert [(one.text, one.note) for one in info.contents][::5] == [("ילקוט מדרשים קדום.", "עמ'\u00a01-10"), (LETTER, "עמ'\u00a045-52")]
    [ktiv] = [source for source in info.sources if source.key == "ktiv"]
    [said] = [field for field in ktiv.records[0].fields if field.label == manuscript_info.CONTENTS]
    assert list(said.texts) == list(info.contents) and not info.ask_contents


def test_each_work_has_a_record_under_ktiv_and_its_fields_on_its_line(records):
    marc = records.fetch_marc_data(CODEX)
    info = _info(CODEX, marc, contents=codex_contents.ask(records, CODEX, marc))
    [ktiv] = [source for source in info.sources if source.key == "ktiv"]
    assert [one.work for one in ktiv.records] == ["", *OF_WORKS] and info.records == 7
    assert ktiv.first() is None                                                 # in brief: the codex, never its first work
    said = {field.label: [one.text for one in field.texts] for field in manuscript_info.of_line(info.contents[5], info)}
    assert said["Date"] == ['מאה י"ב-י"ג'] and said["Language"] == ["עברית"] and "Title" not in said      # the line has the name
    assert len(said["Bibliography"]) == 3 and said["Links"] == ["For transcription of text"]
    assert [one.text for one in manuscript_info.of_line(info.contents[1], info)[0].texts] == ["מעשה תורה לרבינו הקדוש."]
    assert any("Golb" in one.searched() or "golb" in one.searched() for one in info.publications)
    assert manuscript_info.of_line(_info(CODEX, marc).contents[0], _info(PLAIN, {"contents": []})) == []


def test_two_works_of_one_name_are_both_there():
    info = _info(PLAIN, {"contents": ["1) דף 1: פיוט.", "2) דף 1: פיוט.", "3) דף 4"]}, contents=Contents(("1) דף 1: פיוט.", "2) דף 1: פיוט.", "3) דף 4")))
    assert [(one.text, one.note) for one in info.contents] == [("פיוט.", "דף\u00a01"), ("פיוט.", "דף\u00a01"), ("דף 4", "")]


def test_a_manuscript_of_one_work_has_no_table_and_asks_nothing():
    info = _info(PLAIN, {"contents": [], "notes": ["x"]})
    assert info.contents == () and not info.ask_contents
    assert not _info(CODEX, {}, contents=None).contents
