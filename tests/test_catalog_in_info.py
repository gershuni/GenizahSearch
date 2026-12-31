# -*- coding: utf-8 -*-
"""Where a Catalog search's words stand in what is known about a manuscript (shared/catalog_in_info.py)."""
from __future__ import annotations

from shared.catalog_in_info import place
from shared.catalog_text_normalize import can_expand, match_spans, parse_query
from shared.catalog_text_service import CatalogMatch
from shared.manuscript_info import Field, Info, Record, Source, Text

SID = "990000412990205171"


def match(text, query, field="RunningTitle", automatic=False):
    """A record of the search file that *query* finds, as ``CatalogTextService.matches`` gives it."""
    terms = parse_query(query)
    spans, _anchor = match_spans(text, terms, can_expand(terms))
    assert spans, "the search would not have found it"
    return CatalogMatch(record_id=1, source="fjms", field=field, lang="he", automatic=automatic, text=text,
                        spans=tuple(spans), exact=True, near=False)


def info(*texts, line=None, facts=()):
    fields = [Field("Title", tuple(texts), "; ")] if texts else []
    return Info(SID, facts=list(facts), sources=[Source("danzig", "Danzig Catalog", [Record(line, fields)])])


def marked(placed):
    return {text: [text[start:end] for start, end in at] for text, at in placed.marks.items()}


def test_the_words_are_marked_where_the_record_stands():
    text = Text("כתובה מפסטאט, שטר כתובה")
    placed = place(info(line=text), [match("כתובה מפסטאט, שטר כתובה", "כתובה")])
    assert marked(placed) == {text.text: ["כתובה", "כתובה"]}
    assert placed.sources == {"Danzig Catalog"} and placed.rest == []


def test_neither_vowels_nor_signs_tell_two_texts_apart():
    placed = place(info(line=Text('פרוש רס"ג: בראשית')), [match("[פֵּרוּשׁ רס״ג] - בראשית", 'רס"ג')])
    assert marked(placed) == {'פרוש רס"ג: בראשית': ['רס"ג']} and not placed.rest


def test_a_word_alone_is_no_place_for_a_record_that_says_more():
    """The word stands in Info, but not what was found: the reader is shown the record itself."""
    note = match("הערת הקטלוג: כתובה זו נקרעה לשניים והודבקה", "כתובה", field="Comment")
    placed = place(info(line=Text("כתובה")), [note])
    assert placed.rest == [note] and not placed.marks and not placed.sources


def test_a_record_that_stands_in_two_fields_is_found_in_both():
    placed = place(info(Text("פירוש משלי"), Text("סעדיה גאון")), [match("פירוש משלי; סעדיה גאון", "משלי סעדיה")])
    assert marked(placed) == {"פירוש משלי": ["משלי"], "סעדיה גאון": ["סעדיה"]} and not placed.rest


def test_a_record_found_by_a_word_that_info_leaves_out_stays_in_the_rest():
    both = match("פירוש משלי; סעדיה גאון", "משלי סעדיה")
    placed = place(info(Text("פירוש משלי")), [both])
    assert placed.rest == [both] and not placed.marks


def test_a_word_said_twice_is_shown_once_at_least():
    """A name with how the manuscript spells it, which Info leaves out."""
    placed = place(info(Text("סעדיה בן יוסף גאון")), [match("סעדיה בן יוסף גאון רבנו סעדיה", "סעדיה", field="Mention")])
    assert marked(placed) == {"סעדיה בן יוסף גאון": ["סעדיה"]} and not placed.rest


def test_a_text_found_only_in_its_translation_is_told_from_one_found_as_written():
    turned = Text("שטר כתובה", stored="A marriage contract")
    kept = Text("ketubba, marriage deed", stored="שטר")
    later = Text("The bride's marriage portion", ask="eng_title")      # a translation may still arrive
    both = Text("Letter", stored="Letter")
    placed = place(info(turned, kept, both, later), [match("A marriage contract", "marriage", automatic=True),
                                                     match("ketubba, marriage deed", "marriage"), match("Letter", "letter"),
                                                     match("The bride's marriage portion", "marriage")])
    assert placed.turned == [turned] and placed.kept == [kept, later] and not placed.rest


def test_what_is_only_in_the_brief_page_is_in_no_catalogue():
    placed = place(Info(SID, facts=[Field("Content", (Text("שו״ת הרא״ש"),))]), [match('שו"ת הרא"ש', 'הרא"ש', field="title")])
    assert placed.marks and not placed.sources and not placed.rest


def test_the_name_of_a_kind_is_not_a_text_of_the_catalogue():
    """Such a word is shown in the reader's language, whatever was found."""
    paper = match("Paper", "paper")
    assert place(info(Text("Paper", word=True)), [paper]).rest == [paper]
