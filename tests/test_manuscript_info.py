# -*- coding: utf-8 -*-
"""What is known about a manuscript, gathered for one place on screen (shared/manuscript_info.py)."""
from __future__ import annotations

import sqlite3
from contextlib import closing

import pytest

from shared import manuscript_info
from shared.manuscript_info import Info, Measured, frame_text, gather

SYS = "990000000000205171"
STORED = manuscript_info._Stored


class Fjms:
    """The Friedberg lists, as small as they can be."""
    detail: dict = {}
    measures: dict = {}
    bibliography: list = []
    domains: list = []
    broken: tuple = ()

    def is_available(self):
        return True

    def _give(self, name, value):
        if name in self.broken:
            raise OSError(name)
        return value

    def get_catalog_detail(self, _sys_id):
        return self._give("detail", self.detail)

    def get_measurements(self, _sys_id):
        return self._give("measures", self.measures)

    def get_bibliography(self, _sys_id):
        return self._give("bibliography", self.bibliography)

    def get_domains(self, _sys_id):
        return self._give("domains", self.domains)

    def get_catalog_refs(self, _sys_id):
        return []


class Nli:
    images: list = []

    def get_folio_images(self, _sys_id):
        return self.images

    def get_physical_metadata(self, _sys_id):
        return None


@pytest.fixture(autouse=True)
def no_stored_translations(monkeypatch):
    class None_:
        princeton: dict = {}

        def __init__(self, *_args):
            pass

        def of(self, _text):
            return ""

        of_oxford = of
    monkeypatch.setattr(manuscript_info, "_Stored", None_)


def read(fjms=None, nli=None, **known):
    return gather(SYS, fjms=fjms or Fjms(), nli=nli or Nli(), **known)


def record(rec_id, source="Danzig Catalog", **more):
    return {"unit_catalog_rec_id": rec_id, "source_name": source, "source_name_heb": "", **more}


def label_of(fields, label):
    return next((one for one in fields if one.label == label), None)


def test_a_source_with_two_records_is_named_once_and_the_shorter_come_first():
    fjms = Fjms()
    fjms.detail = {"records": [record(1, "Schocken", title="א"), record(2, "Schocken", title="ב"), record(3, title="ג")]}
    info = read(fjms, hebrew=False)
    assert [(source.name, len(source.records)) for source in info.sources] == [("Danzig Catalog", 1), ("Schocken", 2)]
    assert info.records == 3


@pytest.mark.parametrize("title, said", [("Commentary on Lamentations", ["Commentary on Lamentations"]),
                                         ("BIBLE", []), ("Lamentations 1:1 - 3", [])])
def test_a_title_that_the_content_does_not_say_is_beside_it(title, said):
    frame = "[$Bible$]Lamentations 1:1 – 3"
    fjms = Fjms()
    fjms.detail = {"records": [record(1, textual_frame_eng=frame, genizah_title_eng=title)]}
    one = read(fjms, hebrew=False).sources[0].records[0]
    assert one.line.text == "Bible: Lamentations 1:1 – 3"
    titles = label_of(one.fields, "Title")
    assert [text.text for text in titles.texts] == said if titles else not said


def test_the_detailed_content_is_there_when_it_says_more_than_the_content():
    fjms = Fjms()
    whole = "[$Mishneh Torah$]: Laws of Kings 1"
    fjms.detail = {"records": [record(1, textual_frame_eng=whole), record(2, textual_frame_eng=whole)],
                   "textual_frames": {1: [{"eng": "[Moses b. Maimon, Mishneh Torah]: Laws of Kings 1", "heb": ""}] * 2,
                                      2: [{"eng": "[Mishneh Torah]: Laws of Kings 1", "heb": ""}]}}
    more, same = read(fjms, hebrew=False).sources[0].records
    assert more.line.text == same.line.text == "Mishneh Torah: Laws of Kings 1"
    assert [text.text for text in label_of(more.fields, "Detailed Content").texts] == [
        "Moses b. Maimon, Mishneh Torah: Laws of Kings 1"]
    assert label_of(same.fields, "Detailed Content") is None


@pytest.mark.parametrize("whole, passages, told", [
    ("@[$פיוט$]: שלח מלאך", {"[פיוט]: שלח מלאך@": "[Poem]: Send an angel"}, "Poem: Send an angel"),
    ("@[$פיוט$] (סליחה): שלח מלאך", {"(סליחה): שלח מלאך": "(Seliha): Send an angel"}, "(Seliha): Send an angel"),
    ("[$פיוט$]: שלח מלאך; [$תפילה$]: מנחה", {"[פיוט]: שלח מלאך": "[Poem]: Send an angel", "[תפילה]: מנחה": ""},
     "Poem: Send an angel; תפילה: מנחה"),
    ("[$פיוט$]: שלח מלאך", {"[פיוט]: שלח מלאך": ""}, ""),
])
def test_a_passage_that_the_content_says_too_leaves_it_its_translation(monkeypatch, whole, passages, told):
    """The passage is not shown a second time, and its stored translation is not lost with it."""
    monkeypatch.setattr(manuscript_info._Stored, "of", lambda _self, text: passages.get(text, ""))
    fjms = Fjms()
    fjms.detail = {"records": [record(1, textual_frame_heb=whole)],
                   "textual_frames": {1: [{"heb": passage, "eng": ""} for passage in passages]}}
    one = read(fjms, hebrew=False).sources[0].records[0]
    assert one.line.stored == told
    assert label_of(one.fields, "Detailed Content") is None


def test_a_record_that_has_only_a_title_is_a_record_of_its_catalogue():
    fjms = Fjms()
    fjms.detail = {"records": [record(1, title="Letter"), record(2, "Goitein"), record(3, "Inventory")], "running_titles": {
        1: [{"running_title": "Letter"}], 2: [{"running_title": "A letter of thanks"}], 3: [{"running_title": "Box 7"}]}}
    info = read(fjms, hebrew=False)
    assert {source.name: [one.line.text for one in source.records] for source in info.sources} == {
        "Danzig Catalog": ["Letter"], "Goitein": ["A letter of thanks"]}


@pytest.mark.parametrize("hebrew, title, contents", [(True, "תפילות", "סליחות"), (False, "", "")])
def test_oxfords_part_has_the_translation_kept_for_it(monkeypatch, tmp_path, hebrew, title, contents):
    """Kept with the titles' translations, so nothing is asked of the network for it."""
    from shared.translation_service import TranslationService
    kept = tmp_path / "libraries_translations.db"
    with closing(sqlite3.connect(kept)) as db, db:
        db.execute("CREATE TABLE oxford_translations (english_text TEXT, hebrew_text TEXT)")
        db.executemany("INSERT INTO oxford_translations VALUES (?, ?)", [("Prayers", "תפילות"), ("Selihot", "סליחות")])
    monkeypatch.setattr(TranslationService, "_find_titles_db", staticmethod(lambda: str(kept)))
    for other in ("_find_pgp_db", "_find_fjms_db"):
        monkeypatch.setattr(TranslationService, other, staticmethod(lambda: None))
    monkeypatch.setattr(manuscript_info, "_Stored", STORED)
    [oxford] = read(part={"title": "Prayers", "contents": " Selihot\n", "provenance": "Bought in 1896"}, hebrew=hebrew).sources
    [one] = oxford.records
    [inside] = label_of(one.fields, "Contents").texts
    assert [(text.text, text.stored) for text in (one.line, inside)] == [("Prayers", title), ("Selihot", contents)]
    assert [text.text for text in label_of(one.fields, "Provenance").texts] == ["Bought in 1896"]
    assert (one.line.ask, inside.ask) == ("part_title", "part_contents")        # asked for where none is kept


def test_facts_are_said_once_however_many_records_say_them():
    fjms = Fjms()
    paper = {"FragmentMaterial": [{"value": "Paper", "value_heb": "נייר"}]}
    fjms.detail = {"records": [record(1, num_folio=2), record(2, num_folio=2)], "fields": {1: paper, 2: paper}}
    facts = read(fjms, title="תוספתא").facts
    assert [text.text for text in label_of(facts, "Material").texts] == ["נייר"]
    folios = label_of(facts, "Folios").texts
    assert [(text.text, text.note) for text in folios] == [("2", "by the catalogues")]
    assert facts[0].texts[0].text == "תוספתא"


def test_the_narrower_domain_alone_is_said_and_leads_to_its_list():
    fjms = Fjms()
    fjms.domains = [{"domain": "Rabbinic Literature", "domain_heb": 'ספרות חז"ל', "parent_domain": ""},
                    {"domain": "Tosefta", "domain_heb": "תוספתא", "parent_domain": "Rabbinic Literature", "parent_domain_heb": 'ספרות חז"ל'}]
    [text] = label_of(read(fjms).facts, "Domain").texts
    assert text.text == 'ספרות חז"ל › תוספתא'
    assert text.href.startswith("domain:") and "Tosefta" in text.href


def test_one_list_that_cannot_be_read_does_not_hide_the_rest():
    fjms = Fjms()
    fjms.broken = ("detail", "measures", "domains")
    fjms.bibliography = [{"article_author_heb": "כהן", "running_title_heb": "ספר", "mention_type": "Index"}]
    info = read(fjms, title="פיוט")
    assert len(info.publications) == 1 and info.facts and not info.sources


def test_ktivs_record_gives_what_can_be_translated_a_key():
    marc = {"english_title": "Tosefta", "date": "13th century", "notes": ["First", "NumFolio->3"], "subjects": ["Halakha"]}
    info = read(meta={"marc": marc, "title": "תוספתא", "collection_storage": {"collection_name": "ENA", "ob_box": "3"}})
    [ktiv] = [source for source in info.sources if source.key == "ktiv"]
    assert ktiv.first().text == "תוספתא"
    fields = ktiv.records[0].fields
    assert label_of(fields, "English Title").texts[0].ask == "eng_title"
    assert [(text.text, text.ask) for text in label_of(fields, "Notes").texts] == [("First", "note_0"), ("3", "note_1")]
    assert label_of(fields, "Collection & Storage").texts[0].text == "ENA, Box 3"


def test_princetons_tags_lead_to_a_search():
    info = read(princeton={"document_type": "Letter", "description": "A letter", "tags": ["India Trade"], "pgp_url": "https://x/1"})
    [source] = info.sources
    assert (source.key, source.href, source.first().text) == ("princeton", "https://x/1", "A letter")
    assert label_of(source.records[0].fields, "Tags").texts[0].href == "tag:India Trade"


def measured(number, side="1r", leaf="—", **more):
    return {"FGP": f"C{number}", "Image_Side": side, "Bifolio_Side": leaf, "Page_Width_cm": 10.0, "Page_Height_cm": 20.0,
            "Written_Width_cm": 8.0, "Written_Height_cm": 15.5, "Num_Lines": 16, "Avg_Line_Height_Text_mm": 5.0,
            "Text_Density_per10cm": 36.8,
            "Top_Margin_cm": 1.0, "Bottom_Margin_cm": 2.0, "Right_Margin_cm": 1.0, "Left_Margin_cm": 1.0, **more}


def test_the_spacing_is_from_line_to_line_not_the_letters_height():
    fjms = Fjms()
    fjms.measures = {"computed": [measured(7)]}
    [one] = read(fjms).measured
    assert one.spacing == pytest.approx((155 - 5) / 15)
    assert (one.letters, one.density) == (5.0, 36.8)
    assert (one.margins, one.leaf) == ((1.0, 2.0, 1.0, 1.0), "")


def test_the_photographs_are_in_the_order_of_the_pages_and_the_one_shown_is_told():
    fjms, nli = Fjms(), Nli()
    nli.images = [{"fgp_image_number_id": "9", "folio_label": "1r"}, {"fgp_image_number_id": "7", "folio_label": "1v"}]
    fjms.measures = {"computed": [measured(7), measured(9, leaf="Left"), measured(9, leaf="Right")]}
    info = read(fjms, nli)
    assert [(one.fgp, one.label, one.leaf) for one in info.measured] == [
        ("C9", "1r", "Left"), ("C9", "1r", "Right"), ("C7", "1v", "")]
    assert [one.fgp for one in info.of_page(2, 2)] == ["C7"]
    assert info.of_page(0) == []


@pytest.mark.parametrize("frame, said", [
    ("[$Piyyut$] (Yotzer): אגיל", "Piyyut (Yotzer): אגיל"),
    ("[$Tosefta$]", "Tosefta"),
    ("", ""),
])
def test_a_frame_is_written_as_a_reader_writes_it(frame, said):
    assert frame_text(frame) == said


def test_nothing_known_is_empty():
    assert read().empty()
    assert not Info(SYS, measured=[Measured("C1", "1r")]).empty()
