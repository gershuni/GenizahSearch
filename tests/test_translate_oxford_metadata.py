# -*- coding: utf-8 -*-
"""What the script of Oxford's translations asks for, and what it takes for whole (scripts/translate_oxford_metadata.py)."""
from __future__ import annotations

import json
import re
import sqlite3
from contextlib import closing

import pytest

from scripts.translate_oxford_metadata import (
    faults, in_letters, languages, main, numbers_lost, texts_of, translated,
)

LONG = "Fragments of Babylonian Talmud ברכות Language(s): Hebrew a. from רשע וטוב לו to שמעון בן יוחי"
WHOLE = "קטעים מתלמוד בבלי ברכות שפה: עברית א. מרשע וטוב לו עד שמעון בן יוחי"


def test_each_text_is_asked_for_once_and_what_has_no_english_is_not():
    part = {"metadata": {"title": "Prayers ", "contents": "רהט", "provenance": "Provenance and Acquisition Bought in 1906."}}
    shelfmark = {"metadata": {"title": "MS. Syr. d. 32 (P)", "contents": "Prayers"}}
    assert texts_of({"a": {"1": part, "2": shelfmark}, "b": {"1": {}}}) == {
        "Prayers": "title", "Provenance and Acquisition Bought in 1906.": "provenance"}


@pytest.mark.parametrize("hebrew, wrong", [
    (WHOLE, []),
    ("א. מרשע וטוב לו עד שמעון בן יוחי", ["quoted Hebrew is missing", "the languages are missing", "length"]),
    (WHOLE.replace("עברית", "ערבית"), ["the languages are missing"]),
    ("Fragments of the Babylonian Talmud", ["no Hebrew"]),
    (WHOLE + " עוד" * 60, ["length", "repeats itself"]),
])
def test_what_does_not_say_all_the_english_says_is_told(hebrew, wrong):
    found = faults(LONG, hebrew)
    assert len(found) == len(wrong) and all(one.startswith(start) for one, start in zip(found, wrong)), found


def test_a_name_in_todays_spelling_is_not_missing():
    assert faults("Mishnah סוטא, קידושין", "משנה סוטה, קידושין") == []
    assert faults("Alfasi on מגלה", "אלפסי על מגילה") == []
    assert faults("Liturgies (פזמון)", "פיוטים") == ["quoted Hebrew is missing: פזמון"]


def test_a_translation_with_a_fault_is_asked_for_again_in_pieces():
    english = " ".join(f"Leaf {at} has a prayer for the Sabbath with vowel points." for at in range(1, 6))      # 55 words
    asked = []

    def ask(piece):
        asked.append(piece)
        return "תפילה" if piece == english else " ".join(
            f"בדף {at} תפילה לשבת עם ניקוד שלם." for at in re.findall(r"Leaf (\d)", piece))
    hebrew, wrong = translated(english, ask)
    assert not wrong and hebrew.count("תפילה לשבת") == 5
    assert asked[0] == english and " ".join(asked[1:]) == english       # the whole, then its pieces


def test_the_better_of_two_faulty_ones_is_kept_with_its_faults():
    assert translated(LONG, lambda _piece: None) == ("", ["the service gave nothing"])
    hebrew, wrong = translated(LONG, lambda _piece: "א. מרשע וטוב לו")
    assert hebrew == "א. מרשע וטוב לו שפה: עברית א. מרשע וטוב לו" and wrong


@pytest.mark.parametrize("english, hebrew, lost", [
    ("Isaiah lii. 7 to 10", "ישעיהו נ\"ב 7 עד י", []),
    ("Isaiah lii. 7 to 10", "ישעיהו ל\"ב 7 עד 10", ["lii. 7"]),
    ("Psalms cxiii. 4 to cxvi. 6", "תהלים קיג, ד עד קיז, ו", ["cxvi. 6"]),
    ("Exodus i. 10 to ii. 1", "שמות א. 10 to ii. 1", ["ii. 1"]),
    ("fol. 132, l. 26 to fol. 132b, l. 15", "דף קלב, שורה 26 עד דף קלב:, שורה טו", []),
    ("Ḥullin fol. 132", "חולין דף קלג", ["132"]),
    ("ff. 14 to 16b", "דפים יד-טזב", []),
    ("The 9th of Ab, 1441", "תשעה באב", ["1441"]),
    ("Jewish Quarterly Review, vi. 704", "Jewish Quarterly Review, vi. 704, נדפס", []),
])
def test_a_number_that_was_lost_or_changed_is_told(english, hebrew, lost):
    assert numbers_lost(english, hebrew) == lost


def test_chapters_that_come_back_wrong_are_asked_for_in_letters():
    assert in_letters("Isaiah lix. 3 to lxii. 9, l. 5, vol. viii. p. 558, cxv") == "Isaiah נט, 3 to סב, 9, l. 5, vol. ח. p. 558, קטו"
    assert in_letters("Pss. 17,11 to 18,9 and 18,27-43, Num.1, 36-46, ill") == "Pss. יז,יא to יח,ט and יח,כז-מג, Num.1, 36-46, ill"
    # A page of a printed book, and not a folio
    assert in_letters("Zunz, p. 674,1 and Ber. 13,2") == "Zunz, p. 674,1 and Ber. יג,ב"
    said = {"Isaiah lix. 3 to lxii. 9": "ישעיהו לט. 3 עד סב. 9", "Isaiah נט, 3 to סב, 9": "ישעיהו נט, ג עד סב, ט"}
    assert translated("Isaiah lix. 3 to lxii. 9", said.__getitem__) == ("ישעיהו נט, ג עד סב, ט", [])


def test_the_leaf_a_text_opens_with_is_not_left_to_the_service():
    assert translated("Fol. 78 Prayers", {"Prayers": "תפילות"}.__getitem__) == ("דף 78 תפילות", [])
    assert translated("Fols. 25a, 26b Prayers", {"Prayers": "תפילות"}.__getitem__) == ("דפים 25א, 26ב תפילות", [])
    assert translated("Fol. 78", {"Fol. 78": "דף 78"}.__getitem__) == ("דף 78", [])


def test_the_languages_a_text_names_are_not_left_to_the_service():
    said = {"Responsa": 'שו"ת', "a. from רשע": "א. מרשע"}
    english = "Fol. 14 Responsa Language(s): Hebrew, Judeo-Arabic a. from רשע"
    assert translated(english, said.__getitem__) == ('דף 14 שו"ת שפות: עברית, ערבית-יהודית א. מרשע', [])
    assert languages("Hebrew, Hebrew") == "שפה: עברית"
    assert languages("Palestinian Syriac") == "שפה: סורית ארץ-ישראלית"


def test_what_a_person_wrote_is_not_asked_for_again(tmp_path, monkeypatch):
    db, source = tmp_path / "copy.db", tmp_path / "source.json"
    source.write_text(json.dumps({"MS. Heb. a. 1": {n: {"metadata": {"title": f"The {n} בבא"}} for n in ("three", "two")}}),
                      encoding="utf-8")
    with closing(sqlite3.connect(db)) as made:
        made.execute("CREATE TABLE oxford_translations (english_text TEXT PRIMARY KEY, hebrew_text TEXT, field_type TEXT, translated_at TEXT)")
        made.executemany("INSERT INTO oxford_translations VALUES (?, ?, 'title', ?)",
                         [("The three בבא", "שלוש הבבות", "2026-12-29 by hand"), ("The two בבא", "שתי הבבות", "2026-12-29")])
        made.commit()
    asked = []
    monkeypatch.setattr("shared.dicta_client.translate_text", lambda text, *_: asked.append(text))
    monkeypatch.setattr("shared.dicta_client.PRIORITY_ACCESS", True)
    monkeypatch.setattr("sys.argv", ["translate", "--db", str(db), "--source", str(source)])
    assert main() == 0
    assert asked and set(asked) == {"The two בבא"}
    with closing(sqlite3.connect(db)) as made:
        assert made.execute("SELECT hebrew_text FROM oxford_translations").fetchall() == [("שלוש הבבות",)]


def test_a_provenance_has_one_heading():
    english = "Provenance and Acquisition Bought in 1906 through J. Offord."
    assert translated(english, lambda piece: {"Bought in 1906 through J. Offord.": "נרכש ב־1906 דרך ג' אופורד."}[piece]) == (
        "מקור ורכישה: נרכש ב־1906 דרך ג' אופורד.", [])
