# -*- coding: utf-8 -*-
"""The search recall harness (scripts/search_recall.py, scripts/search_recall_stats.py,
scripts/measure_search_recall.py) on a tiny index built by the real Indexer and tiny FGP / PGP
sidecars built here -- never the real data, which only a machine with the full index and
sidecars has."""
import json
import os
import sqlite3
import subprocess
import types
from collections import Counter
from unittest.mock import patch

import pytest

tantivy = pytest.importorskip("tantivy")

from scripts import decide_search_recall as dsr  # noqa: E402
from scripts import measure_search_recall as cli  # noqa: E402
from scripts import search_recall as sr  # noqa: E402
from scripts import search_recall_review as srr  # noqa: E402
from scripts import search_recall_stats as ss  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.edition_search_text import search_text  # noqa: E402
from shared.search_engine import SearchEngine  # noqa: E402
from tests.responsa_index_fixture import build, engine as make_engine, uid  # noqa: E402

FAST_MODES = "exact,variants,fuzzy"
GENUZOT_CREDIT = "FGP Transcriptions Team - Genuzos"


# --- words ----------------------------------------------------------------------------------

def test_an_editions_words_and_why_the_others_are_left_out():
    text = "שָׁלוֹם על־פי [ש]לום ר\"ת אבג? 12 كتاب abc ו (עו) א טוב. שלו... ה.ו"
    toks = sr.human_tokens(text)
    assert [t.word for t in toks if t.word] == ["שלום", "על", "פי", "טוב"]
    reasons = Counter(t.reason for t in toks if t.reason)
    assert reasons == Counter({"restored": 1, "abbreviation_or_quote": 1, "doubtful": 1, "digit": 1,
                               "arabic_script": 1, "other_letters": 1, "one_letter": 2,
                               "editorial_sign": 1, "lacuna": 2})


def test_the_htr_is_read_as_exacts_whole_word_rule_reads_it():
    # Lacuna brackets, quotes and marks are looked past; the maqaf and punctuation end a word;
    # digits and Latin continue one.
    assert sr.htr_tokens('ו[שלום עליכם־טוב ע"ב, x12 שָׁלוֹם') == ["ושלום", "עליכם", "טוב", "עב", "x12", "שלום"]


def test_bands():
    assert [sr.length_band(w) for w in ("אב", "אבג", "אבגד", "אבגדה", "אבגדהוזח")] == ["2", "3-4", "3-4", "5-6", "7+"]
    assert [sr.freq_band(x) for x in (0, 9.9, 10, 499, 500)] == ["rare", "rare", "mid", "mid", "common"]
    assert sr.ja_guess(["פי"] * 5 + ["שלום"] * 20) == "ja"
    assert sr.ja_guess(["שלום"] * 25) == "heb"
    assert sr.ja_guess(["פי"]) == "short"
    assert [sr.overlap_band(x) for x in (0.1, 0.3, 0.9)] == ["low", "mid", "high"]


# --- what the editor wrote --------------------------------------------------------------------

def tagged(original, source="pgp", genuzot=False):
    """(word or raw token, tag) of every token of a cleaned edition."""
    st = search_text(original, source, genuzot_marks=genuzot)
    conv = sr.CONVENTION_GENUZOT if genuzot else sr.CONVENTION_STANDARD
    return [(t.word or t.raw, t.tag) for _a, _b, t in sr.edition_tokens(st, conv)]


@pytest.mark.parametrize("source,genuzot,original,expected", [
    # Square brackets restore, under every convention, across words and line breaks.
    ("pgp", False, "שלום [נחמיה רב\nעליכם] טוב", [("שלום", "as_written"), ("[נחמיה", "supplied"),
                                                ("רב", "supplied"), ("עליכם]", "supplied"), ("טוב", "as_written")]),
    # A restoration inside a word: the reading is partly the editor's.
    ("fgp", False, "ע[ם] שלום", [("ע[ם]", "supplied"), ("שלום", "as_written")]),
    # Round brackets restore or expand outside the Genuzot team; the cleaner keeps their letters.
    ("fgp", False, "אלאסוי פד(אה וישלח)", [("אלאסוי", "as_written"), ("פדאה", "supplied"), ("וישלח", "supplied")]),
    ("pgp", False, "ורד אהל אל(כא)לק", [("ורד", "as_written"), ("אהל", "as_written"), ("אלכאלק", "supplied")]),
    # The Genuzot team: (...) deleted, (old){new} a correction, ^...^ =...= between the lines and
    # in the margin, ?...? doubtful, a lone / two readings.
    ("fgp", True, "אחד (מכל) הכבשים", [("אחד", "as_written"), ("מכל", "deleted"), ("הכבשים", "as_written")]),
    ("fgp", True, "קדשך שבעו(עו) עמים", [("קדשך", "as_written"), ("שבעו", "corrected"), ("עמים", "as_written")]),
    ("fgp", True, "אימטויי א(נ){ס}א שם", [("אימטויי", "as_written"), ("אסא", "corrected"), ("שם", "as_written")]),
    ("fgp", True, "אדם אחזמר^ע^ת =ויאמר= ל?ח?ם", [("אדם", "as_written"), ("אחזמרעת", "interlinear"),
                                                ("ויאמר", "interlinear"), ("לחם", "doubtful")]),
    ("fgp", True, "לחלום ב/כאש", [("לחלום", "as_written"), ("ב", "doubtful"), ("כאש", "doubtful")]),
    # Everywhere: ⟦...⟧ struck, \.../ interlinear, (?) a query, dots a lacuna.
    ("pgp", False, "דאר ⟦נאקה⟧ ב⟦ו⟧ל", [("דאר", "as_written"), ("נאקה", "deleted"), ("בל", "corrected")]),
    ("fgp", False, "\\אומרין/ הוא", [("אומרין", "interlinear"), ("הוא", "as_written")]),
    ("pgp", False, "שלום(?) עליכם", [("שלום", "doubtful"), ("עליכם", "as_written")]),
    ("fgp", False, "שלו... טוב.", [("שלו...", "lacuna"), ("טוב", "as_written")]),
])
def test_the_mask_under_both_conventions(source, genuzot, original, expected):
    assert tagged(original, source, genuzot) == expected


def test_a_span_left_open_runs_to_the_end_of_its_text_and_is_counted():
    st = search_text("שלום [רב\nעליכם טוב", "pgp")
    counts = Counter()
    toks = sr.edition_tokens(st, sr.CONVENTION_STANDARD, counts)
    assert [t.tag for _a, _b, t in toks] == ["as_written", "supplied", "supplied", "supplied"]
    assert counts["open_span:supplied"] == 1


# --- what the HTR holds of a word ----------------------------------------------------------

@pytest.mark.parametrize("word,versions,prev,nxt,cls", [
    ("שלום", [["אבג", "שלום"]], None, None, "exact"),
    ("שלום", [["שלוס"], ["אבג", "שלום"]], None, None, "exact"),          # V0.7 holds it
    ("הזקנים", [["חזקנים"]], None, None, "edit1"),
    ("הזקנים", [["חזקניס"]], None, None, "edit2"),
    ("ירושלים", [["ירו", "שלים"]], None, None, "split"),
    ("שלום", [["שלוםעליכם"]], None, "עליכם", "merged"),
    ("עליכם", [["שלוםעליכם"]], "שלום", None, "merged"),
    ("הזקנים", [["אחר", "לגמרי"]], None, None, "absent"),
])
def test_page_classes(word, versions, prev, nxt, cls):
    assert sr.classify_word(word, versions, prev, nxt)["class"] == cls


def test_the_closest_reading_is_reported_whatever_the_class():
    got = sr.classify_word("ירושלים", [["ירו", "שלים", "ירושלם"]])
    assert got["class"] == "split" and got["closest"] == "ירושלם" and got["distance"] == 1


def test_phrase_classes():
    assert sr.classify_phrase(["שלום", "עליכם"], [["אבג", "שלום", "עליכם"]])["class"] == "phrase_exact"
    assert sr.classify_phrase(["שלום", "עליכם"], [["שלוםעליכם"]])["class"] == "phrase_merged"
    assert sr.classify_phrase(["שלום", "עליכם"], [["עליכם", "אבג", "שלום"]])["class"] == "phrase_words_apart"
    assert sr.classify_phrase(["שלום", "עליכם"], [["שלום"]])["class"] == "phrase_other"


def test_the_reading_of_each_occurrence_and_the_letter_confusions():
    human = "שלום לכל אחינו הזקנים הישרים הכשרים אשר בסורא ובפומבדיתא".split()
    htr = "שלום לכל אחינו חזקנים הישרים הכש רים אשר בסורא ובפומבדיתא".split()
    readings = sr.align_readings(human, htr)
    assert [r["op"] for r in readings] == ["same", "same", "same", "sub", "same", "split", "same", "same", "same"]
    assert readings[3]["reading"] == "חזקנים" and readings[3]["confident"]
    counts = Counter()
    sr.count_confusions(human, readings, counts)
    assert counts[("sub", "ה", "ח")] == 1 and counts[("split", "", "")] == 1 and counts[("same_words", "", "")] == 7


def test_an_unanchored_stretch_feeds_no_confusion():
    readings = sr.align_readings(["הזקנים"], ["חזקנים"])
    assert not readings[0]["confident"]
    counts = Counter()
    sr.count_confusions(["הזקנים"], readings, counts)
    assert ("sub", "ה", "ח") not in counts


def test_letter_events():
    assert sr.letter_events("הזקנים", "חזקנים") == [("sub", "ה", "ח")]
    assert sr.letter_events("שלום", "שלם") == [("del", "ו", "")]
    assert sr.letter_events("שלם", "שלום") == [("ins", "", "ו")]


# --- the gold -----------------------------------------------------------------------------

def _doc(kind, eid, sid, original, parts, relation="edition", genuzot=False):
    st = search_text(original, kind, genuzot_marks=genuzot)
    return types.SimpleNamespace(kind=kind, edition_id=eid, sys_id=sid, relation=relation, search=st,
                                 boundaries=[dict(p, end=len(st.text) if p.get("end") == -1 else p["end"])
                                             for p in parts], shelfmark="T-S 1.1")


def test_only_the_located_parts_of_editions_are_gold():
    text = "שלום לכל אחינו הזקנים"
    docs = [
        _doc("fgp", 1, "991", text, [{"start": 0, "end": 9, "uid": "IE1_P000001_FL11", "p_num": 1},
                                     {"start": 9, "end": -1, "uid": None}]),
        _doc("pgp", 2, "992", text, [{"start": 0, "end": -1, "uid": None}]),
        _doc("pgp", 3, "993", text, [{"start": 0, "end": -1, "uid": None, "elsewhere": "994"}]),
        _doc("fgp", 4, "991", "a translation", [{"start": 0, "end": -1, "uid": "IE1_P000001_FL11"}],
             relation="translation"),
    ]
    counts = Counter()
    units = list(sr.gold_units_from_documents(docs, counts))
    assert [(u.page_uid, u.sys_id, u.kind, u.edition_id, u.text, u.p_num) for u in units] == [
        ("IE1_P000001_FL11", "991", "fgp", "1", "שלום לכל ", 1)]
    assert [t[0] for t in units[0].tokens] == ["שלום", "לכל"]
    assert counts["parts_unlocated"] == 2 and counts["parts_on_another_fragment"] == 1
    assert counts["documents_translation"] == 1
    assert counts["documents_located"] == 1 and counts["documents_unlocated"] == 2


def test_two_parts_of_one_edition_on_one_page_are_one_text_with_no_phrase_across_them():
    doc = _doc("pgp", 7, "991", "שלום עליכם\nברוך השם", [
        {"start": 0, "end": 10, "uid": "IE1_P000001_FL11"}, {"start": 11, "end": -1, "uid": "IE1_P000001_FL11"}])
    units = list(sr.gold_units_from_documents([doc], Counter()))
    assert len(units) == 1 and units[0].tokens[2] == sr.PART_BREAK
    qs, _ = sr.page_queries(units[0], [["שלום", "עליכם", "ברוך", "השם"]], Counter(), 1, seed=1)
    phrase = next(q for q in qs if q.unit == "phrase2")
    assert phrase.text in ("שלום עליכם", "ברוך השם") and phrase.weight == 2


def test_a_text_the_convention_does_not_reproduce_is_left_out():
    # Cleaned as the Genuzot team's (the struck letters inside a word go), but the row is not
    # one of theirs: cleaned again under its own convention it reads otherwise. Never repaired.
    doc = _doc("fgp", 9, "991", "קדשך שבעו(עו) עמים", [{"start": 0, "end": -1, "uid": "IE1_P000001_FL11"}],
               genuzot=True)
    counts, refused = Counter(), set()
    assert list(sr.gold_units_from_documents([doc], counts, genuzot_ids=set(), refused=refused)) == []
    assert counts["texts_refused_convention_not_reproduced"] == 1 and refused == {"IE1_P000001_FL11"}
    units = list(sr.gold_units_from_documents([doc], Counter(), genuzot_ids={"9"}))
    assert [(t[0], t[2]) for t in units[0].tokens] == [("קדשך", "as_written"), ("שבעו", "corrected"),
                                                       ("עמים", "as_written")]


def test_a_page_is_refused_when_the_mask_and_the_cleaned_tokens_do_not_line_up(tmp_path):
    # The cleaner deletes a lone carriage return, joining two words of the original into one
    # token whose two halves could carry different tags: the text is refused, and so is its page
    # whatever else lands there.
    st = search_text("שלום על\rיכם", "pgp")
    assert st.text == "שלום עליכם"
    with pytest.raises(sr.TextRefused, match="token_mismatch"):
        sr.edition_tokens(st, sr.CONVENTION_STANDARD)
    page = "IE1_P000001_FL11"
    docs = [_doc("pgp", 1, "991", "שלום על\rיכם", [{"start": 0, "end": -1, "uid": page}]),
            _doc("fgp", 2, "991", "שלום עליכם", [{"start": 0, "end": -1, "uid": page}])]
    counts, refused = Counter(), set()
    units = list(sr.gold_units_from_documents(docs, counts, refused=refused))
    assert counts["texts_refused_token_mismatch"] == 1 and refused == {page} and [u.kind for u in units] == ["fgp"]
    sid = next(f"99{k:016d}" for k in range(100) if sr.split_of(f"99{k:016d}") == "tune")
    path = _gold_file(tmp_path, [dict(json.loads(json.dumps(units[0].__dict__)), sys_id=sid)])
    order_counts = Counter()
    assert sr.page_order(path, "tune", 1, order_counts, refused) == []
    assert order_counts["pages_refused_text_checks"] == 1


def test_a_word_inside_a_multi_word_restoration_is_never_sampled():
    doc = _doc("pgp", 5, "991", "שלום [נחמיה זבולון יששכר] עליכם\nברוך השם",
               [{"start": 0, "end": -1, "uid": "IE1_P000001_FL11"}])
    unit = next(sr.gold_units_from_documents([doc], Counter()))
    # Rare, mid and common, so a word of every band would be drawn if it were eligible.
    freq = Counter({"נחמיה": 1, "זבולון": 100, "יששכר": 5000, "שלום": 1, "עליכם": 100, "ברוך": 5000, "השם": 5000})
    for seed in range(20):
        qs, _ = sr.page_queries(unit, [["שלום"]], freq, 1_000_000, seed=seed)
        assert not any(w in q.text for q in qs for w in ("נחמיה", "זבולון", "יששכר"))


def _gold_file(tmp_path, units):
    path = tmp_path / "gold.jsonl"
    with open(path, "w", encoding="utf-8") as fh:
        for u in units:
            fh.write(json.dumps(u, ensure_ascii=False) + "\n")
    return str(path)


def test_a_page_where_two_texts_of_one_source_land_is_not_gold(tmp_path):
    sid = next(f"99{k:016d}" for k in range(100) if sr.split_of(f"99{k:016d}") == "tune")
    base = {"sys_id": sid, "text": "שלום", "tokens": [["שלום", None, "as_written"]]}
    path = _gold_file(tmp_path, [
        dict(base, page_uid="P1", kind="fgp", edition_id="1"), dict(base, page_uid="P1", kind="fgp", edition_id="2"),
        dict(base, page_uid="P2", kind="fgp", edition_id="3"), dict(base, page_uid="P2", kind="pgp", edition_id="4"),
    ])
    counts = Counter()
    order = sr.page_order(path, "tune", 1, counts)
    assert [uid for _h, uid, _s in order] == ["P2"] and counts["pages_two_texts_one_source"] == 1


def test_an_empty_gold_set_stops_the_run(tmp_path):
    with pytest.raises(sr.HarnessError, match="gold set is empty"):
        sr.collect_gold([], str(tmp_path / "gold.jsonl"))
    assert not os.path.exists(tmp_path / "gold.jsonl")


# --- the split and the sample ---------------------------------------------------------------

def test_the_split_is_by_manuscript_and_is_retrieval_evals():
    from shared.retrieval_eval import EvalQuery
    sid = "990000000000000105"
    qids = [sr.query_id(sid, "IE1_P000001_FL11", slot) for slot in ("rare", "mid", "p2")]
    assert {sr.group_of(q) for q in qids} == {sid}
    assert {EvalQuery(query_id=q, text="", positives=frozenset()).split(sr.SPLIT_SALT) for q in qids} == {
        sr.split_of(sid)}
    assert {sr.split_of(f"99{k:016d}") for k in range(40)} == {"tune", "holdout"}


def _unit(text, uid="IE1_P000001_FL11", sid="991"):
    return sr.GoldUnit(uid, sid, "fgp", "1", text, [[t.raw, t.reason, t.tag] for t in sr.human_tokens(text)])


def test_a_page_gives_one_occurrence_a_band_with_its_weight_and_one_phrase():
    unit = _unit("שלום לכל אחינו הזקנים הישרים [הכ]שרים אשר בסורא שלום")
    freq = Counter({"שלום": 1, "לכל": 50, "אחינו": 60, "הזקנים": 1000, "הישרים": 1000, "אשר": 2000, "בסורא": 1})
    versions = [sr.htr_tokens("שלום לכל אחינו חזקנים הישרים הכשרים אשר בסורא")]
    qs, page = sr.page_queries(unit, versions, freq, 1_000_000, seed=1)     # a count is its rate per million
    words = {q.strata["freq"]: q for q in qs if q.unit == "word"}
    assert sorted(words) == ["common", "mid", "rare"]
    # The weight is the band's eligible occurrences on the page: rare שלום (twice) and בסורא.
    assert (words["rare"].weight, words["mid"].weight, words["common"].weight) == (3, 2, 3)
    phrase = [q for q in qs if q.unit == "phrase2"]
    assert len(phrase) == 1 and "[הכ]שרים" not in phrase[0].text and phrase[0].weight == 6
    again, _ = sr.page_queries(unit, versions, freq, 1_000_000, seed=1)
    assert [q.text for q in again] == [q.text for q in qs]
    assert page["eligible"] == 8 and page["overlap_band"] == "high" and "flag" not in page


def test_a_page_whose_every_word_is_absent_is_flagged_not_dropped():
    unit = _unit("נחמיה זבולון יששכר")
    qs, page = sr.page_queries(unit, [["אחר", "לגמרי"]], Counter(), 1, seed=1)
    assert qs and page["flag"] == sr.FLAG_MISPLACED
    assert all(q.info["page_flag"] == sr.FLAG_MISPLACED for q in qs)


def test_mode_configs_are_the_websites():
    cfgs = {c.name: c for c in sr.mode_configs(sr.MODES)}
    assert cfgs["exact"].engine_mode == "literal"       # web/pages/search_state.py::engine_mode
    assert cfgs["exact"].config_id == "exact"
    assert (cfgs["variants"].settings["variant_pairs_count"], cfgs["variants"].settings["variant_max_changes"]) == (30, 1)
    assert cfgs["variants_extended"].config_id == "variants_extended-p70x2"
    assert cfgs["variants_maximum"].config_id == "variants_maximum-p150x2"
    assert cfgs["fuzzy"].engine_mode == "fuzzy" and cfgs["fuzzy"].settings["variant_max_changes"] == 2
    with pytest.raises(sr.HarnessError):
        sr.mode_configs(["regex"])


def _judge(tmp_path, text_or_unit, query_text, coverage_letters=1, extra_units=(), refused=()):
    """judge(query, page) for a query on another page, over one gold page of the tune split."""
    sid = next(f"99{k:016d}" for k in range(100) if sr.split_of(f"99{k:016d}") == "tune")
    if isinstance(text_or_unit, str):
        unit = _unit(text_or_unit, uid="GOLD", sid=sid)
    else:
        unit = text_or_unit
        unit.page_uid, unit.sys_id = "GOLD", sid
    units = [unit] + [dict(json.loads(json.dumps(u.__dict__)), page_uid="GOLD", sys_id=sid) for u in extra_units]
    path = _gold_file(tmp_path, [json.loads(json.dumps(u.__dict__)) if hasattr(u, "__dict__") else u for u in units])
    q = sr.Query(f"{sid}#OTHER#p2", query_text, "phrase2", "p2", "OTHER", sid, "fgp", "1", {"unit": "phrase2"})
    ranked = {("v", q.query_id): {"top_uids": ["GOLD"], "top_htr_letters": [coverage_letters]}}
    judge = cli.judge_factory(path, "tune", {q.query_id: q}, ranked, refused=refused)
    return judge(q.query_id, "GOLD")


def test_the_precision_judge_never_matches_across_an_excluded_word(tmp_path):
    assert _judge(tmp_path, "שלום [רב] עליכם", "שלום עליכם") is False


def test_the_precision_judge_never_matches_across_a_part_break(tmp_path):
    doc = _doc("pgp", 7, "991", "טוב שלום\nעליכם טוב", [
        {"start": 0, "end": 8, "uid": "GOLD"}, {"start": 9, "end": -1, "uid": "GOLD"}])
    unit = next(sr.gold_units_from_documents([doc], Counter()))
    assert unit.tokens[2] == sr.PART_BREAK
    assert _judge(tmp_path, unit, "שלום עליכם") is False


def test_the_precision_judge_finds_a_plain_adjacent_phrase(tmp_path):
    assert _judge(tmp_path, "טוב שלום עליכם טוב", "שלום עליכם") is True


def test_a_page_with_two_editions_of_one_source_is_not_judged(tmp_path):
    # Two different FGP texts on one page: not gold, so neither text judges a returned row.
    other = sr.GoldUnit("GOLD", "x", "fgp", "2", "אחר לגמרי",
                        [[t.raw, t.reason, t.tag] for t in sr.human_tokens("אחר לגמרי")])
    assert _judge(tmp_path, "טוב שלום עליכם טוב", "שלום עליכם", extra_units=[other]) is None


def test_a_refused_page_is_not_judged(tmp_path):
    assert _judge(tmp_path, "טוב שלום עליכם טוב", "שלום עליכם", refused={"GOLD"}) is None


# --- the estimators and the labels of the misses ---------------------------------------------------

def test_wilson():
    assert ss.wilson(0, 0) == (0.0, 0.0)
    lo, hi = ss.wilson(50, 100)
    assert lo < 0.5 < hi and round(hi - lo, 2) == 0.19


def test_the_two_estimators_differ_as_computed_by_hand():
    # Page A (manuscript m1): two words found, standing for 1 and 9 occurrences.
    # Page B (manuscript m2): one word missed, standing for 10 occurrences.
    items = [("m1", "m1#A", 1.0, 1.0), ("m1", "m1#A", 9.0, 1.0), ("m2", "m2#B", 10.0, 0.0)]
    pw, ow = ss.point_estimates(items)
    assert pw == pytest.approx(0.5)            # (1 + 0) / 2 pages
    assert ow == pytest.approx(0.5)            # 10 / 20
    # Page A: one found (weight 1), one missed (weight 9); page B: found (weight 10).
    items = [("m1", "m1#A", 1.0, 1.0), ("m1", "m1#A", 9.0, 0.0), ("m2", "m2#B", 10.0, 1.0)]
    pw, ow = ss.point_estimates(items)
    assert pw == pytest.approx(0.75)           # (0.5 + 1) / 2
    assert ow == pytest.approx(11 / 20)        # (1 + 10) / 20


def test_the_bootstrap_resamples_manuscripts_and_is_seeded():
    items = ([("a", "a#1", 1.0, 1.0)] * 10 + [("b", "b#1", 1.0, 0.0)] * 10
             + [("c", "c#1", 1.0, 1.0), ("c", "c#2", 1.0, 0.0)])
    one = ss.estimate(items, resamples=300, seed=5)
    assert one == ss.estimate(items, resamples=300, seed=5)
    lo, hi = one["occurrence_weighted"]["ci95"]
    wl, wh = ss.wilson(11, 22)
    assert hi - lo > wh - wl                   # three manuscripts, not 22 independent words
    assert ss.estimate([("a", "a#1", 1.0, 1.0)], resamples=100, seed=1)["page_weighted"]["ci95"] is None


def _q(qid, unit="word", cls="exact", weight=1, flag=None):
    return sr.Query(qid, "שלום", unit, "rare", qid.split("#")[1], qid.split("#")[0], "fgp", "1",
                    {"unit": unit, "htr_class": cls, "freq": "rare"}, {"page_flag": flag} if flag else {},
                    weight=weight)


def _o(cid, qid, found, **kw):
    return dict({"config_id": cid, "query_id": qid, "found": found, "rank": 0 if found else None, "seconds": 0.1,
                 "error": None, "budget_cut": False, "interrupted": False, "strata": {"unit": "word"},
                 "n_returned": 1}, **kw)


def test_errors_are_never_misses_and_misses_are_told_apart_by_the_variant_budget():
    qs = {f"s{i}#p{i}#rare": _q(f"s{i}#p{i}#rare") for i in range(6)}
    outs = [_o("v", "s0#p0#rare", True), _o("v", "s1#p1#rare", False),
            _o("v", "s2#p2#rare", False, budget_cut=True), _o("v", "s3#p3#rare", False, interrupted=True),
            _o("v", "s4#p4#rare", False, error="ValueError: x"), _o("v", "s5#p5#rare", True, budget_cut=True)]
    s = ss.summarize_restricted(outs, qs, resamples=20, seed=1)
    assert s["errors"] == 1 and s["words"]["all"]["n_queries"] == 5 and s["words"]["all"]["sum_outcome"] == 2
    assert s["words"]["misses"] == {"no_match_full_expansion": 1, "no_match_variant_budget": 1,
                                    "no_match_interrupted": 1}
    assert s["budget_cut"] == 2


def test_a_flagged_page_gives_a_sensitivity_estimate_and_is_never_filtered():
    qs = {"a#1#rare": _q("a#1#rare"), "b#2#rare": _q("b#2#rare", cls="absent", flag=sr.FLAG_MISPLACED)}
    s = ss.summarize_restricted([_o("v", "a#1#rare", True), _o("v", "b#2#rare", False)], qs, resamples=20, seed=1)
    # The headline keeps the flagged page; the figure without it is labelled a sensitivity estimate.
    assert s["words"]["all"]["n_queries"] == 2 and s["words"]["all"]["page_weighted"]["estimate"] == 0.5
    assert s["words"]["sensitivity_without_flagged_pages"]["page_weighted"]["estimate"] == 1.0
    assert s["words"]["budget_signal"] == ss.BUDGET_SIGNAL_NOTE


def test_the_placement_bound_is_claimed_only_from_an_audit():
    # R = 0.8 at a placement error of 0.1: correctly placed pages lie in [0.7/0.9, 0.8/0.9].
    assert ss.placement_bound(0.8, 0.1) == [0.7778, 0.8889]
    assert ss.placement_bound(0.05, 0.1) == [0.0, 0.0556]          # clipped below
    assert ss.placement_bound(0.95, 0.1) == [0.9444, 1.0]          # clipped above
    assert ss.placement_bound(0.5, 1.0) == [0.0, 1.0]
    words = {"page_weighted": {"estimate": 0.8}, "occurrence_weighted": {"estimate": 0.6}}
    assert ss.placement_bounds(words, {"status": "unaudited"}) == {
        "claimed": False, "note": "no bound claimed: placement unaudited"}
    got = ss.placement_bounds(words, {"status": "audited", "error_rate_wilson95": [0.02, 0.1]})
    assert got["claimed"] and got["p_upper"] == 0.1 and got["page_weighted"] == [0.7778, 0.8889]


def test_a_page_error_rate_bounds_only_the_page_weighted_figure():
    # 99 correctly placed one-word pages, all found; one misplaced 900-word page, missed. The
    # occurrence-weighted recall is about 0.099, while every correctly placed occurrence was found:
    # a bound from a page error rate of 0.09 ([0.01, 0.109]) would exclude the truth.
    items = [(f"m{i}", f"m{i}#P", 1.0, 1.0) for i in range(99)] + [("m99", "m99#P", 900.0, 0.0)]
    words = ss.estimate(items, resamples=0, seed=1)
    assert words["occurrence_weighted"]["estimate"] == pytest.approx(0.0991, abs=1e-4)
    got = ss.placement_bounds(words, {"status": "audited", "error_rate_wilson95": [0.0, 0.09]})
    assert got["page_weighted"] == ss.placement_bound(0.99, 0.09) == [0.989, 1.0]
    assert got["occurrence_weighted"] == {"claimed": False,
                                          "note": "no bound claimed: the audit estimates a page error rate"}


@pytest.mark.parametrize("ranked,restricted,cause", [
    ({"rank": 3}, {"found": True}, "found"),
    ({"rank": None, "error": "x"}, {"found": True}, "error"),
    ({"rank": None, "interrupted": True}, {"found": True}, "interrupted"),
    ({"rank": None, "capped": True}, {"found": False, "budget_cut": True}, "variant_budget"),
    ({"rank": None}, {"found": False}, "not_matched"),
    ({"rank": None, "capped": True}, {"found": True}, "candidate_cap"),
    ({"rank": None}, {"found": True}, "below_k"),
])
def test_why_a_user_did_not_see_the_page(ranked, restricted, cause):
    assert ss.ranked_cause(ranked, restricted, 50) == cause


def test_recall_as_a_user_gets_it_counts_every_miss():
    qs = {f"s{i}#p#rare": _q(f"s{i}#p#rare") for i in range(4)}
    base = {"n_returned": 50, "result_total": 60000, "exact_rows": 50, "top_uids": [], "top_htr_letters": [],
            "strata": {"unit": "word"}, "seconds": 1.0}
    ranked = [dict(base, config_id="v", query_id="s0#p#rare", rank=0),
              dict(base, config_id="v", query_id="s1#p#rare", rank=None, capped=True),
              dict(base, config_id="v", query_id="s2#p#rare", rank=None, error="boom"),
              dict(base, config_id="v", query_id="s3#p#rare", rank=None)]
    restricted = {q: {"found": True} for q in qs}
    s = ss.summarize_ranked(ranked, restricted, qs, lambda q, u: None, k=50, resamples=20, seed=1)
    w = s["words"]
    assert w["user_recall@50"]["page_weighted"]["estimate"] == 0.25
    assert w["causes"] == {"found": 1, "candidate_cap": 1, "error": 1, "below_k": 1}
    assert w["conditional_recall@50_without_capped"]["n_queries"] == 3


def test_the_precision_interval_belongs_to_the_precision_beside_it():
    # Ten manuscripts with 50 correct judged rows each, ten with one incorrect row each: the
    # precision is 500 / 510 = 0.9804, a ratio over rows, and its interval must be that ratio's,
    # not the mean over pages (about [0.3, 0.7]).
    qs = {f"m{i}#P#rare": _q(f"m{i}#P#rare") for i in range(20)}
    base = {"n_returned": 50, "result_total": 50, "exact_rows": 50, "top_htr_letters": [], "rank": 0,
            "strata": {"unit": "word"}, "seconds": 1.0, "config_id": "v"}
    ranked = [dict(base, query_id=f"m{i}#P#rare", top_uids=[f"good{j}" for j in range(50)]) for i in range(10)]
    ranked += [dict(base, query_id=f"m{i}#P#rare", top_uids=["bad"]) for i in range(10, 20)]
    s = ss.summarize_ranked(ranked, {q: {"found": True} for q in qs}, qs, lambda q, u: u.startswith("good"),
                            k=50, resamples=500, seed=1)
    assert s["gold_judged_rows"] == 510 and s["gold_judged_precision"] == pytest.approx(0.9804, abs=1e-4)
    lo, hi = s["gold_judged_bootstrap95"]
    assert lo <= 0.9804 <= hi and lo > 0.8


def test_paired_differences_use_the_same_queries_and_weights():
    cfgs = sr.mode_configs(["exact", "fuzzy"])
    qs = {"a#1#rare": _q("a#1#rare", weight=1), "b#2#rare": _q("b#2#rare", weight=3)}
    done = {("exact", "a#1#rare"): _o("exact", "a#1#rare", False), ("exact", "b#2#rare"): _o("exact", "b#2#rare", True),
            (cfgs[1].config_id, "a#1#rare"): _o(cfgs[1].config_id, "a#1#rare", True),
            (cfgs[1].config_id, "b#2#rare"): _o(cfgs[1].config_id, "b#2#rare", True)}
    paired = ss.summarize_paired(cfgs, done, qs, resamples=20, seed=1)
    d = paired[f"{cfgs[1].config_id} - exact"]["all"]
    assert d["page_weighted"]["estimate"] == 0.5 and d["occurrence_weighted"]["estimate"] == 0.25


def test_the_self_check_stops_a_run_where_exact_misses_what_the_htr_holds():
    cfgs = sr.mode_configs(["exact"])
    queries = {f"s{i}#p#rare": _q(f"s{i}#p#rare") for i in range(cli.SELF_CHECK_AFTER)}
    tally = cli.Tally(cfgs, queries)
    for qid in queries:
        tally.add({"config_id": "exact", "query_id": qid, "found": False, "error": None})
    with pytest.raises(sr.HarnessError, match="disagree about what a word is"):
        tally.check()


def test_a_scholarly_edition_in_the_results_stops_the_run():
    class Engine:
        var_mgr = None

        def execute_search(self, *a, **k):
            return [{"uid": "ED:fgp:1", "display": {"id": "991"}}]
    with pytest.raises(sr.HarnessError, match="edition came back"):
        sr.run_search(Engine(), sr.mode_configs(["exact"])[0], "שלום", sys_id="991")


def test_a_search_past_its_time_limit_is_interrupted_not_an_error():
    import time as _time

    class Slow:
        var_mgr = None

        def execute_search(self, *a, progress_callback=None, **k):
            _time.sleep(0.02)
            progress_callback(1, 2)          # past the deadline: raises, as a worker's limit does
            return []
    got = sr.run_search(Slow(), sr.mode_configs(["exact"])[0], "שלום", sys_id="991", timeout=0.001)
    assert got["interrupted"] and got["error"] is None and got["rows"] == []


def test_one_slow_regex_match_is_stopped_at_the_query_time_limit():
    """A single expensive match is bounded by --query-timeout, not only the gaps between
    operations the progress callback sees: the run's own budget reaches the regex module."""
    import time as _time
    from shared import search_regex

    class Backtracking:
        var_mgr = None

        def execute_search(self, *a, **k):
            # Exponential backtracking: about three seconds unbounded on a development machine.
            search_regex.compile(r"(\w|\w\w)+$").search("a" * 30 + "!")
            return [{"uid": "IE1_P000001_FL11"}]
    started = _time.monotonic()
    got = sr.run_search(Backtracking(), sr.mode_configs(["exact"])[0], "שלום", sys_id="991", timeout=0.3)
    assert _time.monotonic() - started < 1.5
    assert got["interrupted"] and got["error"] is None and got["rows"] == []


def test_a_budget_spent_as_the_search_returns_keeps_its_rows():
    from shared import search_regex

    class JustLate:
        var_mgr = None

        def execute_search(self, *a, **k):
            import time as _time
            _time.sleep(0.05)
            return [{"uid": "IE1_P000001_FL11"}]
    got = sr.run_search(JustLate(), sr.mode_configs(["exact"])[0], "שלום", sys_id="991", timeout=0.01)
    assert got["interrupted"] and got["error"] is None and got["rows"] == [{"uid": "IE1_P000001_FL11"}]
    assert issubclass(search_regex.SearchBudgetExceeded, TimeoutError)


# --- the placement audit and the holdout registration -----------------------------------

def test_the_placement_audit_reads_back_its_verdicts(tmp_path):
    pages = [{"page_uid": f"P{i}", "sys_id": "991", "edition_first_lines": "שלום"} for i in range(80)]
    rows = ss.audit_pages(pages, seed=3)
    assert len(rows) == ss.AUDIT_PAGES and rows == ss.audit_pages(pages, seed=3)
    path = tmp_path / "placement_audit.csv"
    ss.write_placement_audit(str(path), rows)
    text = path.read_text(encoding="utf-8-sig").splitlines()
    # Each row ends in the empty verdict and note columns: write the verdicts in.
    marked = [text[0]] + [",".join(line.split(",")[:-2] + ["right" if i % 10 else "wrong", ""])
                          for i, line in enumerate(text[1:])]
    path.write_text("\n".join(marked) + "\n", encoding="utf-8")
    got = ss.read_placement_audit(str(path), {p["page_uid"] for p in pages})
    assert (got["right"], got["wrong"], got["error_rate"]) == (54, 6, 0.1)
    with pytest.raises(sr.HarnessError, match="not in this run's sample"):
        ss.read_placement_audit(str(path), {"P0"})


def test_a_registration_is_its_contents(tmp_path):
    reg = {"question": "q", "configs": ["exact"], "metric": "page_weighted", "margin": 0.03, "cells": [],
           "seed": 1, "slice": 0, "gold_hash": "x"}
    path = tmp_path / "r.json"
    path.write_text(json.dumps(reg), encoding="utf-8")
    full, rid = ss.load_registration(str(path))
    assert full["slice_pages"] == ss.SLICE_PAGES
    path.write_text(json.dumps(dict(reg, margin=0.02)), encoding="utf-8")
    assert ss.load_registration(str(path))[1] != rid
    path.write_text(json.dumps({"question": "q"}), encoding="utf-8")
    with pytest.raises(sr.HarnessError, match="lacks"):
        ss.load_registration(str(path))
    with pytest.raises(sr.HarnessError, match="affords 2 slice"):
        ss.holdout_slice([(i, f"P{i}", "s") for i in range(5)], 2, 2)


# --- the tiny world: a real index and two sidecars ------------------------------------------

WORDS = ("שלום לכל אחינו הזקנים הישרים הכשרים אשר בסורא ובפומבדיתא וכל ישראל ברוך השם "
         "אשר בחר בנו מכל העמים ונתן לנו את תורתו הקדושה ומצותיו הטובות והדברים האלה "
         "כתבנו אליכם בעניין הכתובה של האשה פי דלך ואן לזם אלי עלי הדא").split()
SUPPLIED = ("נחמיה", "זבולון", "יששכר")
N_MS = 16


def sid(k):
    return f"99{k:016d}"


def human_page(k, p):
    return "\n".join(" ".join(WORDS[(k * 7 + p * 11 + line * 5 + i) % len(WORDS)] for i in range(6))
                     for line in range(4))


def corrupt(text, kind):
    """The page's HTR: the edition itself, with letter confusions, with spacing errors, or
    another text altogether."""
    words = text.split()
    if kind == 0:
        return text
    if kind == 1:
        return " ".join(w.replace("ב", "כ", 1) if i % 3 == 0 else w.replace("ה", "ח", 1) if i % 3 == 1 else w
                        for i, w in enumerate(words))
    if kind == 2:
        out, i = [], 0
        while i < len(words):
            if i % 5 == 0 and i + 1 < len(words):
                out.append(words[i] + words[i + 1])
                i += 2
            else:
                out.append(words[i][:2] + " " + words[i][2:] if i % 5 == 2 and len(words[i]) > 3 else words[i])
                i += 1
        return " ".join(out)
    return "טקסט אחר לגמרי שאין בו דבר מן הנוסח"


def make_world(root):
    v08, v07, fgp, pgp_src, pgp_frag, images, lib = [], [], [], [], [], {}, []
    for k in range(N_MS):
        s, ie = sid(k), 100 + k
        lib.append(f"{s},,T-S {k}.1,{'CUL' if k % 2 else 'JTS'},,,,")
        for p in (1, 2):
            v08.append((s, ie, p, corrupt(human_page(k, p), k % 4)))
            if k % 5 == 0:
                v07.append((s, ie, p, human_page(k, p)))
        if k % 3 != 2:      # FGP: placed by C-number on the NLI image list
            images[s] = [{"fgp_image_number_id": f"{k}1", "folio_label": "1r", "image_name": f"img{k}1"},
                         {"fgp_image_number_id": f"{k}2", "folio_label": "1v", "image_name": f"img{k}2"}]
            genuzot = k % 6 == 1
            for p in (1, 2):
                text = human_page(k, p)
                if p == 1:          # words an editor supplied, the HTR cannot have: never sampled
                    text += "\n[" + " ".join(SUPPLIED) + "]"
                if genuzot:         # a word the Genuzot team marks as partly deleted
                    text += "\nקדשך שבעו(עו) עמים"
                fgp.append((k * 10 + p, s, f"C{k}{p}", "Digital Edition", text, f"1{'rv'[p - 1]}",
                            ("recto", "verso")[p - 1], GENUZOT_CREDIT if genuzot else "Other team"))
            fgp.append((k * 10 + 5, s, f"C{k}1", "Digital Translation", "a translation", "1r", "recto", "Other team"))
        else:               # PGP: linked as the verso of a two-page fragment
            pgp_src.append((1000 + k, 500 + k, "Digital Edition", human_page(k, 2)))
            pgp_frag.append((500 + k, s, "verso"))
    index = build(os.path.join(root, "index"), v08, v07)
    fgp_db, pgp_db = os.path.join(root, "fgp.db"), os.path.join(root, "pgp.db")
    con = sqlite3.connect(fgp_db)
    con.execute("CREATE TABLE fgp_transcriptions (id INTEGER PRIMARY KEY, sys_id TEXT, c_number TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, sections TEXT, page_info TEXT, "
                "image_side TEXT, folio_num INTEGER, source_credit TEXT, source_credit_he TEXT, "
                "source_credit_en TEXT, text_source TEXT, image_id TEXT)")
    con.executemany("INSERT INTO fgp_transcriptions (id, sys_id, c_number, doc_relation, content, image_side, "
                    "page_info, source_credit_en, folio_num, text_source) VALUES (?,?,?,?,?,?,?,?,1,'gate3:docx')",
                    fgp)
    con.commit()
    con.close()
    con = sqlite3.connect(pgp_db)
    con.execute("CREATE TABLE document_sources (id INTEGER PRIMARY KEY, pgpid INTEGER, source_scholar TEXT, "
                "doc_relation TEXT, language TEXT, content TEXT, content_length INTEGER, source_url TEXT, "
                "notes TEXT, sequence_order INTEGER, sections TEXT)")
    con.execute("CREATE TABLE document_fragments (id INTEGER PRIMARY KEY, document_id INTEGER, sys_id TEXT, "
                "shelfmark TEXT, sequence_order INTEGER, page_info TEXT, iiif_url TEXT)")
    con.executemany("INSERT INTO document_sources (id, pgpid, doc_relation, content) VALUES (?,?,?,?)", pgp_src)
    con.executemany("INSERT INTO document_fragments (document_id, sys_id, page_info) VALUES (?,?,?)", pgp_frag)
    con.commit()
    con.close()
    libraries = os.path.join(root, "libraries.csv")
    with open(libraries, "w", encoding="utf-8") as fh:
        fh.write("system_number,oxford_part_id,call_numbers,library_code,,,,titles\n" + "\n".join(lib) + "\n")
    return {"index": index, "fgp": fgp_db, "pgp": pgp_db, "images": images, "libraries": libraries}


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    w = make_world(str(tmp_path_factory.mktemp("recall-world")))
    patches = [patch.object(Config, "INDEX_DIR", w["index"]),
               patch.object(Config, "BROWSE_MAP", os.path.join(w["index"], "browse_map.pkl"))]
    for p in patches:
        p.start()
    SearchEngine._shared_browse_map = None
    engine = make_engine(w["index"])
    w["engine"] = engine
    try:
        yield w
    finally:
        engine.close_index()
        SearchEngine._shared_browse_map = None
        for p in reversed(patches):
            p.stop()


def run_cli(world, out, *extra, factory=None, images=None, defaults=True):
    argv = ["--out", str(out), "--index-dir", world["index"], "--fgp-db", world["fgp"], "--pgp-db", world["pgp"],
            "--libraries-csv", world["libraries"], "--resamples", "30", *extra]
    if defaults:
        argv += ["--modes", FAST_MODES, "--pages", "4", "--rank-sample", "3"]
    return cli.main(argv, engine_factory=factory or (lambda _d: world["engine"]),
                    folio_images_for=images or (lambda s: [dict(i) for i in world["images"].get(s, [])]))


def read_lines(path):
    return [json.loads(x) for x in path.read_text(encoding="utf-8").splitlines() if x.strip()]


def test_a_mode_finds_what_the_htr_misread_and_exact_does_not(world):
    """The measurement itself, on a page whose HTR reads ה as ח: Exact misses the edition's
    word, Basic's ה=ח pair and Fuzzy find it -- restricted to the manuscript, complete."""
    k = 1                                   # kind 1: letter confusions
    s, page = sid(k), uid(100 + k, 1)
    htr = sr.htr_tokens(sr.page_versions(world["engine"], page)[0][1])
    word = next(w for w in human_page(k, 1).split() if w not in htr and "ה" in w and "ב" not in w)
    q = sr.Query(sr.query_id(s, page, "mid"), word, "word", "mid", page, s, "fgp", "11", {"unit": "word"})
    got = {c.name: sr.restricted_outcome(world["engine"], c, q)["found"]
           for c in sr.mode_configs(["exact", "variants", "fuzzy"])}
    assert got == {"exact": False, "variants": True, "fuzzy": True}
    ranked = sr.ranked_outcome(world["engine"], sr.mode_configs(["fuzzy"])[0], q, k=50)
    assert ranked["rank"] is not None and page in ranked["top_uids"] and ranked["result_total"] >= 1
    # What the results page shows of each row is kept for the blind review's sheet.
    n = len(ranked["top_uids"])
    assert len(ranked["top_snippets"]) == len(ranked["top_sys_ids"]) == len(ranked["top_shelfmarks"]) == n
    assert ranked["top_snippets"][ranked["rank"]].count("*") >= 2 and ranked["top_sys_ids"][ranked["rank"]] == s


def test_the_page_versions_are_both_htr_versions(world):
    texts = sr.page_versions(world["engine"], uid(100, 1))
    assert [src for src, _t in texts] == ["V0.8", "V0.7"]
    assert sr.page_versions(world["engine"], "IE999_P000001_FL9991") == []


def test_a_dev_run_end_to_end(world, tmp_path):
    out = tmp_path / "dev"
    assert run_cli(world, out) == cli.EXIT_COMPLETE
    for name in ("run.json", "gold.jsonl", "gold_meta.json", "sample.jsonl", "sample_meta.json", "outcomes.jsonl",
                 "outcomes_ranked.jsonl", "summary.json", "queries.csv", "confusions.csv", "placement_audit.csv",
                 "paired_restricted.jsonl", "paired_ranked.jsonl"):
        assert (out / name).exists(), name
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    assert summary["complete"] is True and summary["placement"] == {"status": "unaudited"}
    assert set(summary["configs"]) == {"exact", "variants-p30x1", "fuzzy-v2-p30x2"}
    gold = summary["gold"]
    assert gold["units_pgp"] > 0 and gold["units_fgp"] > 0 and gold["documents_translation"] > 0
    assert gold["tokens_tag_supplied"] > 0 and gold["tokens_tag_corrected"] > 0
    # Nothing the editor supplied, and nothing but as-written words, is ever sampled.
    sample = read_lines(out / "sample.jsonl")
    assert not any(w in q["text"] for q in sample for w in SUPPLIED + ("שבעו",))
    assert len({q["page_uid"] for q in sample}) == 4 and all(q["weight"] >= 1 for q in sample)
    assert all(sr.split_of(q["sys_id"]) == "tune" for q in sample)
    outcomes = read_lines(out / "outcomes.jsonl")
    assert len(outcomes) == 3 * len(sample)
    exact_class = [o for o in outcomes if o["config_id"] == "exact" and o["strata"]["htr_class"] == "exact"]
    assert exact_class and all(o["found"] for o in exact_class)
    words = summary["configs"]["exact"]["restricted"]["words"]
    assert words["all"]["page_weighted"]["estimate"] is not None
    assert words["all"]["occurrence_weighted"]["estimate"] is not None
    assert "sensitivity_without_flagged_pages" in words
    assert summary["training_overlap"] == {"setting": "unknown", "label": ss.TRAINING_OVERLAP_LABELS["unknown"]}
    assert summary["configs"]["exact"]["placement_bound"]["claimed"] is False
    ranked = summary["configs"]["fuzzy-v2-p30x2"]["ranked"]
    assert ranked["n"] == 3 and sum(ranked["words"]["causes"].values()) + sum(ranked["phrases"]["causes"].values()) == 3
    assert "fuzzy-v2-p30x2 - exact" in summary["paired"]
    assert summary["holdout_slices_afforded"]["slice_pages"] == ss.SLICE_PAGES
    # The unweighted paired dump is the paired analysis script's own format.
    from scripts import analyze_paired_outcomes as apo
    dump = apo.load(str(out / "paired_restricted.jsonl"))
    res = apo.analyze(dump["fuzzy-v2-p30x2"], dump["exact"], k=1, margin=0.03, resamples=50, seed=1, min_stratum_n=1)
    assert res["n"] == len(sample)


def test_a_stopped_run_resumes_where_it_stopped(world, tmp_path):
    out = tmp_path / "resume"
    assert run_cli(world, out, "--limit", "1") == cli.EXIT_STOPPED
    first = (out / "outcomes.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(first) == 3
    assert json.loads((out / "summary.json").read_text(encoding="utf-8"))["complete"] is False
    assert run_cli(world, out) == cli.EXIT_COMPLETE
    lines = read_lines(out / "outcomes.jsonl")
    keys = [(o["config_id"], o["query_id"]) for o in lines]
    assert len(keys) == len(set(keys))
    assert lines[:3] == [json.loads(x) for x in first]
    assert run_cli(world, out, "--seed", "7") == cli.EXIT_REFUSED       # never mixed with another run


def test_a_resume_under_other_search_conditions_is_refused(world, tmp_path):
    out = tmp_path / "conditions"
    assert run_cli(world, out, "--limit", "1", "--query-timeout", "30") == cli.EXIT_STOPPED
    # Another time limit, or the other matching route, would mix two conditions in one run.
    assert run_cli(world, out, "--query-timeout", "45") == cli.EXIT_REFUSED
    assert run_cli(world, out, "--query-timeout", "30", "--native-matching") == cli.EXIT_REFUSED
    assert run_cli(world, out, "--query-timeout", "30") == cli.EXIT_COMPLETE
    run = json.loads((out / "run.json").read_text(encoding="utf-8"))
    assert run["definition"]["query_timeout_s"] == 30.0 and run["definition"]["native_matching"] is False


def _overrunning(monkeypatch, kind, times):
    """sr.<kind>_outcome, with Fuzzy's first search of that kind reported as taking 5.5 s past
    the time limit the first *times* times it is run."""
    name = f"{kind}_outcome"
    original = getattr(sr, name)
    state = {"target": None, "overran": 0, "runs": 0}

    def outcome(engine, cfg, q, **kw):
        o = original(engine, cfg, q, **kw)
        if cfg.config_id == "fuzzy-v2-p30x2":
            state["target"] = state["target"] or q.query_id
            if q.query_id == state["target"]:
                state["runs"] += 1
                if state["overran"] < times:
                    state["overran"] += 1
                    o = dict(o, seconds=kw["timeout"] + 5.5)
        return o
    monkeypatch.setattr(sr, name, outcome)
    return state


def _counts(path):
    c = json.loads(path.read_text(encoding="utf-8"))["overruns"]
    return c["dropped_and_rerun"], c["kept_after_second_overrun"], c["awaiting_rerun"]


@pytest.mark.parametrize("kind, file", [("restricted", "outcomes.jsonl"), ("ranked", "outcomes_ranked.jsonl")])
def test_a_search_over_its_limit_is_dropped_and_run_again_by_the_next_invocation(world, tmp_path, monkeypatch,
                                                                                  kind, file):
    state = _overrunning(monkeypatch, kind, times=1)
    out = tmp_path / "over"
    assert run_cli(world, out) == cli.EXIT_STOPPED
    key = ("fuzzy-v2-p30x2", state["target"])
    assert key not in {(o["config_id"], o["query_id"]) for o in read_lines(out / file)}
    dropped = read_lines(out / "overruns.jsonl")
    assert [(r["kind"], r["config_id"], r["query_id"]) for r in dropped] == [(kind, *key)]
    assert dropped[0]["seconds"] > dropped[0]["limit_s"] == 65.0
    assert _counts(out / "run.json") == _counts(out / "summary.json") == (0, 0, 1)
    # The next invocation runs it again; within the limit now, it is stored as any search is.
    assert run_cli(world, out) == cli.EXIT_COMPLETE
    stored = [o for o in read_lines(out / file) if (o["config_id"], o["query_id"]) == key]
    assert len(stored) == 1 and not stored[0].get("overrun") and state["runs"] == 2
    assert _counts(out / "run.json") == _counts(out / "summary.json") == (1, 0, 0)


def test_a_search_over_its_limit_twice_is_kept_flagged_and_counted(world, tmp_path, monkeypatch):
    state = _overrunning(monkeypatch, "restricted", times=2)
    out = tmp_path / "twice"
    assert run_cli(world, out) == cli.EXIT_STOPPED
    assert run_cli(world, out) == cli.EXIT_COMPLETE
    stored = [o for o in read_lines(out / "outcomes.jsonl") if (o["config_id"], o["query_id"]) ==
              ("fuzzy-v2-p30x2", state["target"])]
    assert len(stored) == 1 and stored[0]["overrun"] is True and stored[0]["seconds"] == 65.5
    assert _counts(out / "run.json") == _counts(out / "summary.json") == (1, 1, 0)
    assert len(read_lines(out / "overruns.jsonl")) == 1
    assert run_cli(world, out) == cli.EXIT_COMPLETE and state["runs"] == 2          # nothing runs a third time


def test_a_search_at_its_limit_and_five_seconds_is_stored():
    assert not sr.overran({"seconds": 65.0}, 60) and sr.overran({"seconds": 65.0001}, 60)


DROP = object()     # _register(..., key=DROP) leaves the key out


@pytest.fixture(autouse=True)
def _this_checkout_counts_as_clean(monkeypatch):
    """A holdout run refuses tracked files with changes (cli.check_exact_code). The holdout
    tests run on this checkout's HEAD while it is being edited, so here this checkout's own
    changes are not seen; any other repository's are (test_the_exact_code_check_reads_the_repository),
    and a test that needs this checkout dirty says so."""
    real = getattr(cli, "changed_tracked_files", None)
    monkeypatch.setattr(cli, "changed_tracked_files",
                        lambda repo=cli.ROOT: [] if os.path.realpath(repo) == os.path.realpath(cli.ROOT)
                        else real(repo), raising=False)


def _index_of(world):
    from shared.editions_indexer import file_fingerprint
    engine = world["engine"]
    return {"meta_json_sha256": file_fingerprint(os.path.join(world["index"], "tantivy_db", "meta.json"))["sha256"],
            "num_docs": engine.searcher.num_docs, "format": engine.index_format_status()["format"]}


def _register(world, tmp_path, gold_hash, name="r1", **over):
    """A complete, frozen registration of the tiny world: its index, the conditions run_cli
    runs under, frozen on this checkout's HEAD."""
    reg = dict({"question": "Is Fuzzy no worse than Exact?", "configs": ["exact", "variants-p30x1", "fuzzy-v2-p30x2"],
                "metric": "page_weighted restricted recall", "margin": 0.03,
                "cells": [{"id": "words", "pair": ["exact", "fuzzy-v2-p30x2"], "unit": "word", "searches": "restricted",
                           "estimator": "page_weighted", "rule": "lb95_one_sided >= -margin"}],
                "seed": sr.DEFAULT_SEED, "slice": 0, "slice_pages": 2, "gold_hash": gold_hash, "rank_sample": 0,
                "query_timeout_s": 60, "native_matching": False, "training_overlap": "unknown", "resamples": 30,
                "index": _index_of(world), "freeze": {"dev_commit": cli.git_commit(), "private_commit": "0" * 40}},
               **over)
    reg = {k: v for k, v in reg.items() if v is not DROP}
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(reg), encoding="utf-8")
    return str(path)


def test_the_holdout_is_registered_ledgered_and_looked_at_once(world, tmp_path):
    dev = tmp_path / "dev"
    assert run_cli(world, dev, "--rank-sample", "0") == cli.EXIT_COMPLETE
    gold_hash = json.loads((dev / "summary.json").read_text(encoding="utf-8"))["gold_hash"]
    ledger = tmp_path / "ledger.jsonl"
    r1 = _register(world, tmp_path, gold_hash)

    def holdout(out, *extra):
        return run_cli(world, tmp_path / out, "--split", "holdout", "--ledger", str(ledger), *extra, defaults=False)

    # Refused without a registration, before anything is written.
    assert holdout("h0") == cli.EXIT_REFUSED and not (tmp_path / "h0" / "run.json").exists()
    # Refused when an argument differs from the registration.
    assert holdout("h1", "--registration", r1, "--seed", "7") == cli.EXIT_REFUSED
    assert holdout("h1", "--registration", r1, "--modes", "exact") == cli.EXIT_REFUSED
    assert holdout("h1", "--registration", _register(world, tmp_path, "0" * 64, "bad")) == cli.EXIT_REFUSED
    # Registered, stopped, resumed from its own reservation, recorded.
    assert holdout("h2", "--registration", r1, "--limit", "1") == cli.EXIT_STOPPED
    assert holdout("h2", "--registration", r1) == cli.EXIT_COMPLETE
    entries = read_lines(ledger)
    consumed = [e for e in entries if e.get("type") == ss.CONSUMED]
    assert len(consumed) == 1 and consumed[0]["look"] == 1 and len(consumed[0]["pages"]) == 2
    assert sum(e.get("type") == "reservation" for e in entries) == 3
    assert sum(e.get("type", "record") == "record" for e in entries) == 3
    assert json.loads((tmp_path / "h2" / "summary.json").read_text(encoding="utf-8"))["holdout"]["look"] == 1
    sample = read_lines(tmp_path / "h2" / "sample.jsonl")
    assert sample and all(sr.split_of(q["sys_id"]) == "holdout" for q in sample)
    # A larger sample overlapping the consumed pages, under another registration: refused, unless
    # asked for as another look, and then recorded and reported as look 2.
    r2 = _register(world, tmp_path, gold_hash, "r2", slice_pages=3)
    assert holdout("h3", "--registration", r2) == cli.EXIT_REFUSED
    assert holdout("h3b", "--registration", r2, "--another-look") == cli.EXIT_COMPLETE
    assert json.loads((tmp_path / "h3b" / "summary.json").read_text(encoding="utf-8"))["holdout"]["look"] == 2
    # A slice no run has touched is a first look.
    assert holdout("h4", "--registration", _register(world, tmp_path, gold_hash, "r3", slice_pages=1, slice=4)) \
        == cli.EXIT_COMPLETE
    # r1 again: refused, its directory complete; with --another-look its pages' third look.
    assert holdout("h5", "--registration", r1) == cli.EXIT_REFUSED
    assert holdout("h2", "--registration", r1) == cli.EXIT_REFUSED            # complete, nothing to resume
    assert holdout("h6", "--registration", r1, "--another-look") == cli.EXIT_COMPLETE
    summary = json.loads((tmp_path / "h6" / "summary.json").read_text(encoding="utf-8"))
    assert summary["holdout"]["look"] == 3
    looks = sorted(e["look"] for e in read_lines(ledger) if e.get("type") == ss.CONSUMED)
    assert looks == [1, 1, 2, 3]          # r1, r3, r2 (another look), r1 (another look)


def test_a_refused_holdout_run_measures_and_writes_nothing(world, tmp_path):
    dev = tmp_path / "dev"
    assert run_cli(world, dev, "--rank-sample", "0") == cli.EXIT_COMPLETE
    gold_hash = json.loads((dev / "summary.json").read_text(encoding="utf-8"))["gold_hash"]
    ledger, r1 = tmp_path / "ledger.jsonl", _register(world, tmp_path, gold_hash)
    args = ("--split", "holdout", "--ledger", str(ledger), "--registration", r1)
    assert run_cli(world, tmp_path / "first", *args, defaults=False) == cli.EXIT_COMPLETE
    # The slice is consumed: a new directory without --another-look is refused before anything
    # derived from the transcriptions is computed or written.
    second = tmp_path / "second"
    assert run_cli(world, second, *args, defaults=False) == cli.EXIT_REFUSED
    for name in ("sample.jsonl", "sample_meta.json", "confusions.csv", "placement_audit.csv", "outcomes.jsonl"):
        assert not (second / name).exists(), name
    # Asked for, the look is recorded before it measures, and it then writes its files.
    assert run_cli(world, second, *args, "--another-look", defaults=False) == cli.EXIT_COMPLETE
    for name in ("sample.jsonl", "sample_meta.json", "confusions.csv"):
        assert (second / name).exists(), name
    assert json.loads((second / "summary.json").read_text(encoding="utf-8"))["holdout"]["look"] == 2


def test_every_mode_runs(world, tmp_path):
    out = tmp_path / "all"
    rc = run_cli(world, out, "--modes", ",".join(sr.MODES), "--pages", "1", "--no-phrases", "--rank-sample", "0",
                 defaults=False)
    assert rc == cli.EXIT_COMPLETE
    assert len(json.loads((out / "summary.json").read_text(encoding="utf-8"))["configs"]) == 5
    # --skip-modes leaves a mode out of the default set.
    rc = run_cli(world, tmp_path / "skip", "--skip-modes", "variants_extended,variants_maximum", "--pages", "1",
                 "--no-phrases", "--rank-sample", "0", defaults=False)
    assert rc == cli.EXIT_COMPLETE
    assert len(json.loads((tmp_path / "skip" / "summary.json").read_text(encoding="utf-8"))["configs"]) == 3


def test_the_placement_audit_file_comes_back_into_the_headline(world, tmp_path):
    out = tmp_path / "audit"
    assert run_cli(world, out, "--rank-sample", "0") == cli.EXIT_COMPLETE
    path = out / "placement_audit.csv"
    lines = path.read_text(encoding="utf-8-sig").splitlines()
    assert len(lines) == 5 and "browse?sys_id=" in lines[1]         # the four sampled pages, each with its address
    marked = [lines[0]] + [",".join(line.split(",")[:-2] + ["wrong" if i == 0 else "right", ""])
                           for i, line in enumerate(lines[1:])]
    path.write_text("\n".join(marked) + "\n", encoding="utf-8")
    assert run_cli(world, out, "--rank-sample", "0", "--placement-audit", str(path),
                   "--training-overlap", "yes") == cli.EXIT_COMPLETE
    summary = json.loads((out / "summary.json").read_text(encoding="utf-8"))
    placement = summary["placement"]
    assert (placement["wrong"], placement["right"], placement["error_rate"]) == (1, 3, 0.25)
    bound = summary["configs"]["exact"]["placement_bound"]
    recall = summary["configs"]["exact"]["restricted"]["words"]["all"]["page_weighted"]["estimate"]
    assert bound["claimed"] and bound["p_upper"] == placement["error_rate_wilson95"][1]
    assert bound["page_weighted"] == ss.placement_bound(recall, bound["p_upper"])
    # The training-overlap label follows the setting of the run that wrote the summary.
    assert summary["training_overlap"]["setting"] == "yes"


def test_refusals(world, tmp_path):
    from scripts.measure_search_recall import ROOT
    assert run_cli(world, os.path.join(ROOT, "eval", "recall-out")) == cli.EXIT_REFUSED
    assert not os.path.exists(os.path.join(ROOT, "eval", "recall-out"))
    out = tmp_path / "r"
    argv = ["--out", str(out), "--index-dir", world["index"], "--fgp-db", str(tmp_path / "none.db"),
            "--pgp-db", world["pgp"]]
    assert cli.main(argv, engine_factory=lambda _d: world["engine"], folio_images_for=lambda s: []) == cli.EXIT_REFUSED
    assert cli.main(argv[:4] + ["--fgp-db", world["fgp"], "--pgp-db", world["pgp"]],
                    engine_factory=lambda _d: world["engine"]) == cli.EXIT_REFUSED       # no --nli-db
    closed = types.SimpleNamespace(searcher=None)
    assert run_cli(world, tmp_path / "noindex", factory=lambda _d: closed) == cli.EXIT_REFUSED
    # No FGP row can be placed without its images, and PGP is left out: nothing is gold.
    assert run_cli(world, tmp_path / "nogold", "--sources", "fgp", images=lambda s: []) == cli.EXIT_REFUSED
    assert run_cli(world, tmp_path / "toomany", "--pages", "500", defaults=False) == cli.EXIT_REFUSED
    assert run_cli(world, tmp_path / "tunereg", "--registration", "x.json") == cli.EXIT_REFUSED


# --- a holdout registration holds the run to its conditions, its index and its freeze ----------

@pytest.fixture(scope="module")
def gold_hash(world, tmp_path_factory):
    out = tmp_path_factory.mktemp("gold-hash") / "dev"
    assert run_cli(world, out, "--modes", "exact", "--pages", "1", "--no-phrases", "--rank-sample", "0",
                   defaults=False) == cli.EXIT_COMPLETE
    return json.loads((out / "summary.json").read_text(encoding="utf-8"))["gold_hash"]


def _holdout(world, tmp_path, out, reg, *extra):
    return run_cli(world, tmp_path / out, "--split", "holdout", "--ledger", str(tmp_path / "ledger.jsonl"),
                   "--registration", reg, *extra, defaults=False)


def _untouched(tmp_path, out):
    """Refused before anything is written: no run in the directory, no page consumed."""
    ledger = tmp_path / "ledger.jsonl"
    entries = read_lines(ledger) if ledger.exists() else []
    return not (tmp_path / out / "run.json").exists() and not any(e.get("type") == ss.CONSUMED for e in entries)


def test_a_holdout_run_is_held_to_the_registered_search_conditions(world, gold_hash, tmp_path, capsys):
    reg = _register(world, tmp_path, gold_hash)
    for extra, said in ((("--query-timeout", "30"), "--query-timeout (registered 60 s)"),
                        (("--native-matching",), "--native-matching (registered off)"),
                        (("--training-overlap", "yes"), "--training-overlap (registered unknown)"),
                        (("--resamples", "50"), "--resamples (registered 30)")):
        assert _holdout(world, tmp_path, "h", reg, *extra) == cli.EXIT_REFUSED, extra
        assert said in capsys.readouterr().err and _untouched(tmp_path, "h"), extra
    for key in ss.HOLDOUT_REQUIRED:
        lacking = _register(world, tmp_path, gold_hash, "lacking", **{key: DROP})
        assert _holdout(world, tmp_path, "h", lacking) == cli.EXIT_REFUSED, key
        assert f"lacks {key}" in capsys.readouterr().err and _untouched(tmp_path, "h"), key
    # A decision the harness could not compute is refused before the slice is consumed.
    prose = _register(world, tmp_path, gold_hash, "prose", guards=[
        {"id": "time", "kind": "time", "pair": ["exact", "fuzzy-v2-p30x2"], "searches": ["restricted"],
         "rule": "no more than a quarter slower"}])
    assert _holdout(world, tmp_path, "h", prose) == cli.EXIT_REFUSED
    assert "is not 'mean_seconds_ratio" in capsys.readouterr().err and _untouched(tmp_path, "h")
    # Not given, or given as registered: the registration's.
    reg = _register(world, tmp_path, gold_hash, "r45", query_timeout_s=45, training_overlap="yes")
    assert _holdout(world, tmp_path, "h45", reg, "--query-timeout", "45") == cli.EXIT_COMPLETE
    run = json.loads((tmp_path / "h45" / "run.json").read_text(encoding="utf-8"))
    assert run["definition"]["query_timeout_s"] == 45.0 and run["definition"]["native_matching"] is False
    summary = json.loads((tmp_path / "h45" / "summary.json").read_text(encoding="utf-8"))
    assert summary["training_overlap"]["setting"] == "yes" and summary["query_timeout_s"] == 45.0


def test_a_holdout_run_resumes_only_on_the_commit_that_started_it(world, gold_hash, tmp_path, capsys, monkeypatch):
    reg = _register(world, tmp_path, gold_hash)
    assert _holdout(world, tmp_path, "h", reg, "--limit", "1") == cli.EXIT_STOPPED
    started = (tmp_path / "h" / "run.json").read_text(encoding="utf-8")
    capsys.readouterr()
    real_commit = cli.git_commit
    monkeypatch.setattr(cli, "git_commit", lambda: "f" * 40)
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED
    said = capsys.readouterr().err
    assert "resumes only on the commit that started it" in said and "f" * 12 in said
    assert (tmp_path / "h" / "run.json").read_text(encoding="utf-8") == started       # no invocation added
    monkeypatch.setattr(cli, "git_commit", real_commit)
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_COMPLETE
    # A tune run may still be resumed on other code: it says so, and run.json lists each invocation.
    assert run_cli(world, tmp_path / "tune", "--limit", "1") == cli.EXIT_STOPPED
    monkeypatch.setattr(cli, "git_commit", lambda: "f" * 40)
    capsys.readouterr()
    assert run_cli(world, tmp_path / "tune") == cli.EXIT_COMPLETE
    assert "resumed on other code" in capsys.readouterr().out


def test_a_holdout_run_is_held_to_the_registered_index(world, gold_hash, tmp_path, capsys):
    index = _index_of(world)
    for key, value in (("meta_json_sha256", "0" * 64), ("num_docs", index["num_docs"] + 1),
                       ("format", 3 - index["format"])):
        reg = _register(world, tmp_path, gold_hash, key, index=dict(index, **{key: value}))
        assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED, key
        err = capsys.readouterr().err
        assert "is not the registered one" in err and key in err and _untouched(tmp_path, "h"), key


def test_a_holdout_registration_must_be_frozen_on_this_code(world, gold_hash, tmp_path, capsys, monkeypatch):
    head = cli.git_commit()
    for freeze, said in (({"dev_commit": None, "private_commit": "a" * 40}, "freeze.dev_commit is empty"),
                         ({"dev_commit": head, "private_commit": None}, "freeze.private_commit is empty"),
                         ({}, "freeze.dev_commit and freeze.private_commit are empty"),
                         (None, "is not frozen"),
                         ({"dev_commit": "HEAD", "private_commit": "a" * 40}, "must be a commit id"),
                         ({"dev_commit": "f" * 40, "private_commit": "a" * 40}, "is not a commit of this repository")):
        reg = _register(world, tmp_path, gold_hash, "unfrozen", freeze=freeze)
        assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED, freeze
        assert said in capsys.readouterr().err and _untouched(tmp_path, "h"), freeze
    # Frozen on this commit, given short, while the checkout is at a later one (built on it or
    # not): refused, naming both. (The real history: test_the_exact_code_check_reads_the_repository.)
    reg = _register(world, tmp_path, gold_hash, "short", freeze={"dev_commit": head[:12], "private_commit": "a" * 40})
    real_head = cli.head_commit
    monkeypatch.setattr(cli, "head_commit", lambda repo=cli.ROOT: "e" * 40)
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED
    said = capsys.readouterr().err
    assert f"this checkout is at {'e' * 40}, not freeze.dev_commit {head}" in said and _untouched(tmp_path, "h")
    monkeypatch.setattr(cli, "head_commit", real_head)
    # A tracked file changed: refused, naming the file.
    monkeypatch.setattr(cli, "changed_tracked_files", lambda repo=cli.ROOT: ["scripts/search_recall.py"])
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED
    said = capsys.readouterr().err
    assert "tracked files have changes: scripts/search_recall.py" in said and _untouched(tmp_path, "h")
    monkeypatch.setattr(cli, "changed_tracked_files", lambda repo=cli.ROOT: [])
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_COMPLETE      # the short id is HEAD's


def _git_repo(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    empty = tmp_path / "gitconfig"
    empty.write_text("", encoding="utf-8")
    env = dict(os.environ, GIT_CONFIG_GLOBAL=str(empty), GIT_CONFIG_NOSYSTEM="1", GIT_AUTHOR_NAME="t",
               GIT_AUTHOR_EMAIL="t@example.invalid", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@example.invalid")

    def git(*a):
        return subprocess.run(["git", *a], cwd=repo, env=env, capture_output=True, text=True,
                              check=True).stdout.strip()
    git("init", "-q")
    return repo, git


def test_the_exact_code_check_reads_the_repository(tmp_path):
    repo, git = _git_repo(tmp_path)
    (repo / "a.py").write_text("a = 1\n", encoding="utf-8")
    git("add", "a.py")
    git("commit", "-q", "-m", "first")
    first = git("rev-parse", "HEAD")
    git("commit", "-q", "--allow-empty", "-m", "second")
    second = git("rev-parse", "HEAD")
    r = str(repo)
    cli.check_exact_code(second, repo=r)
    cli.check_exact_code(second[:9], repo=r)                        # a short id is resolved
    for commit, said in ((first, f"this checkout is at {second}, not freeze.dev_commit {first}"),
                         ("f" * 40, "is not a commit of this repository")):
        with pytest.raises(sr.HarnessError) as err:
            cli.check_exact_code(commit, repo=r)
        assert said in str(err.value)
    (repo / "notes.txt").write_text("untracked\n", encoding="utf-8")
    cli.check_exact_code(second, repo=r)                            # an untracked file is not the code
    (repo / "a.py").write_text("a = 2\n", encoding="utf-8")
    with pytest.raises(sr.HarnessError) as err:
        cli.check_exact_code(second, repo=r)
    assert "tracked files have changes: a.py" in str(err.value)


def test_a_holdout_registration_names_a_candidate_only_with_its_switch(world, gold_hash, tmp_path, capsys,
                                                                       monkeypatch):
    from shared.fuzzy_profiles import MAXSHORT, SWITCH_ENV
    maximum, fuzzy = (c.config_id for c in sr.mode_configs(["variants_maximum", "fuzzy"]))
    configs = [maximum, MAXSHORT, fuzzy]
    reg = _register(world, tmp_path, gold_hash, configs=configs, cells=[
        {"id": "words", "pair": [maximum, MAXSHORT], "unit": "word", "searches": "restricted",
         "estimator": "page_weighted", "rule": "lb95_one_sided >= -margin"}])
    monkeypatch.delenv(SWITCH_ENV, raising=False)
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_REFUSED
    err = capsys.readouterr().err
    assert MAXSHORT in err and f"{SWITCH_ENV}=1" in err and _untouched(tmp_path, "h")
    monkeypatch.setenv(SWITCH_ENV, "1")
    assert _holdout(world, tmp_path, "h", reg) == cli.EXIT_COMPLETE
    # The registered order is the run's order.
    run = json.loads((tmp_path / "h" / "run.json").read_text(encoding="utf-8"))
    assert [c["config_id"] for c in run["definition"]["configs"]] == configs
    assert [e["policy_id"] for e in read_lines(tmp_path / "ledger.jsonl") if e.get("type") == "reservation"] == configs
    assert set(json.loads((tmp_path / "h" / "summary.json").read_text(encoding="utf-8"))["configs"]) == set(configs)


# --- the decision's rules, and the decision on a run written by hand -----------------------------

A, B, F = "variants_maximum-p150x2", "fuzzy-maxshort-v1", "fuzzy-v2-p30x2"
TWO_LETTERS = ("על", "כי", "לא")


def _decision_registration(**over):
    reg = {"question": "q", "configs": [A, B, F], "metric": "m", "margin": 0.01, "seed": 11, "slice": 0,
           "slice_pages": 40, "gold_hash": "g", "phrases": True, "rank_sample": 160, "rank_k": 50,
           "sources": ["fgp", "pgp"], "query_timeout_s": 60, "native_matching": False, "training_overlap": "yes",
           "resamples": 200, "index": {"meta_json_sha256": "0" * 64, "num_docs": 1, "format": 2},
           "freeze": {"dev_commit": cli.git_commit(), "private_commit": "b" * 40},
           "cells": [{"id": "words", "pair": [A, B], "unit": "word", "searches": "restricted",
                      "estimator": "page_weighted", "rule": "lb95_one_sided >= -margin"}],
           "guards": [{"id": "first-50", "pair": [F, B], "unit": "word", "searches": "unrestricted",
                       "estimator": "page_weighted user_recall@50", "rule": "lb95_one_sided >= -0.02"},
                      {"id": "time", "kind": "time", "pair": [F, B], "searches": ["restricted", "unrestricted"],
                       "rule": "mean_seconds_ratio <= 1.25"},
                      {"id": "two-letter-review", "kind": "review", "pair": [F, B], "word_letters": 2,
                       "rows_per_word": 3, "min_judgeable_per_mode": 6, "seed": 7, "resamples": 200,
                       "sheet_seed": 5, "rule": "lb95_one_sided >= -0.05"}]}
    reg.update(over)
    return reg


def test_the_decisions_rules_are_read_from_the_registration():
    rules = {r["id"]: r for r in ss.decision_rules(_decision_registration())}
    assert rules["words"]["threshold"] == -0.01 and rules["words"]["group"] == "cell"
    assert (rules["words"]["seed"], rules["words"]["resamples"]) == (11, 200)          # the registration's
    assert (rules["first-50"]["kind"], rules["first-50"]["k"], rules["first-50"]["threshold"]) == ("paired", 50, -0.02)
    assert rules["time"]["threshold"] == 1.25 and rules["time"]["searches"] == ["restricted", "unrestricted"]
    assert (rules["two-letter-review"]["seed"], rules["two-letter-review"]["threshold"]) == (7, -0.05)


def _guard(i, **over):
    def change(reg):
        guards = [dict(g) for g in reg["guards"]]
        guards[i].update(over)
        reg["guards"] = [{k: v for k, v in g.items() if v is not DROP} for g in guards]
    return change


@pytest.mark.parametrize("change, said", [
    (lambda reg: reg.update(cells=[]), "at least one rule"),
    (_guard(1, kind="speed"), "kind 'speed'"),
    (_guard(1, rule="mean seconds no more than 1.25 times"), "is not 'mean_seconds_ratio"),
    (_guard(2, modes=[B, F], pair=DROP), "unknown key(s) modes"),
    (_guard(0, pair=[F, "exact"]), "pair must name two different configurations"),
    (_guard(0, estimator="page_weighted"), "user_recall@<k>"),
    (_guard(0, estimator="page_weighted user_recall@60"), "outside the 50 rows"),
    (_guard(0, rule="lb95_one_sided <= 0.02"), "is not 'lb95_one_sided >= or >"),
    (_guard(1, searches=["restricted", "everywhere"]), "searches must list"),
    (_guard(2, min_judgeable_per_mode=DROP), "min_judgeable_per_mode"),
    (_guard(2, sheet_seed=DROP), "sheet_seed"),
    (_guard(2, id="first-50"), "share the id"),
    (lambda reg: reg.update(rank_sample=0), "rank_sample is 0"),
    (lambda reg: reg.update(phrases=False, cells=[dict(reg["cells"][0], unit="phrase")]), "phrases is false"),
    (lambda reg: reg.update(guards=reg["guards"] + [dict(reg["guards"][2], id="second-review")]),
     "a registration takes one review guard"),
])
def test_a_decision_the_harness_cannot_compute_is_refused(change, said):
    reg = _decision_registration()
    change(reg)
    with pytest.raises(sr.HarnessError) as err:
        ss.decision_rules(reg)
    assert said in str(err.value)


def _decision_run(tmp_path, reg=None, *, found=None, seconds=None, rank=None, recorded=True, weight=None,
                  error=None):
    """A holdout run's files written by hand: 40 manuscripts of one page, each with three words
    (one of two letters) and a phrase, all searched unrestricted too. Every configuration finds
    every query, at the top, in 1 s, without an error, unless *found(config, k[, slot])*,
    *seconds(config, searches)*, *rank(config, k)* or *error(config, k, slot)* say otherwise; a
    query weighs 1 + k % 2 unless *weight(slot)* says otherwise. Returns (registration file, its
    id, the run directory)."""
    import inspect
    from dataclasses import asdict
    reg = reg or _decision_registration()
    tmp_path.mkdir(parents=True, exist_ok=True)
    reg_path = tmp_path / "registration.json"
    reg_path.write_text(json.dumps(reg, ensure_ascii=False), encoding="utf-8")
    reg_id = ss.load_registration(str(reg_path))[1]
    out = tmp_path / "run"
    out.mkdir()
    queries = []
    for k in range(40):
        s, page = sid(k), f"IE{k}_P000001_FL{k}1"
        for slot, text, unit in (("rare", TWO_LETTERS[k % 3], "word"), ("mid", "הדברים", "word"),
                                 ("common", "ישראל", "word"), ("p2", "על הדבר", "phrase2")):
            queries.append(sr.Query(sr.query_id(s, page, slot), text, unit, slot, page, s, "fgp", "1",
                                    {"unit": unit}, {}, weight(slot) if weight else 1 + k % 2))
    with open(out / "sample.jsonl", "w", encoding="utf-8") as fh:
        for q in queries:
            fh.write(json.dumps(asdict(q), ensure_ascii=False) + "\n")
    restricted, ranked = [], []
    by_slot = found is not None and len(inspect.signature(found).parameters) == 3
    for k_q, q in enumerate(queries):
        k = k_q // 4
        for cid in reg["configs"]:
            hit = (found(cid, k, q.slot) if by_slot else found(cid, k)) if found else True
            restricted.append({"config_id": cid, "query_id": q.query_id, "interrupted": False,
                               "error": error(cid, k, q.slot) if error else None,
                               "found": hit, "budget_cut": False,
                               "seconds": seconds(cid, "restricted") if seconds else 1.0, "strata": q.strata})
            ranked.append({"config_id": cid, "query_id": q.query_id, "error": None, "interrupted": False,
                           "capped": False, "rank": rank(cid, k) if rank else 0, "n_returned": 3,
                           "result_total": 3, "seconds": seconds(cid, "unrestricted") if seconds else 1.0,
                           "top_uids": [f"{cid}:{q.text}:{i}" for i in range(3)], "top_htr_letters": [9, 9, 9],
                           "exact_rows": 0, "strata": q.strata})
    for name, rows in (("outcomes.jsonl", restricted), ("outcomes_ranked.jsonl", ranked)):
        with open(out / name, "w", encoding="utf-8") as fh:
            for o in rows:
                fh.write(json.dumps(o, ensure_ascii=False) + "\n")
    (out / "holdout.json").write_text(json.dumps({"registration_id": reg_id, "look": 1, "recorded": recorded}),
                                      encoding="utf-8")
    return str(reg_path), reg_id, out


def _review(tmp_path, reg_id, verdict=None, words=TWO_LETTERS, drop=0, uid=None, **over):
    """The scored review of the run _decision_run writes: every word's three rows in each mode."""
    rows = [{"word": w, "mode": m, "rank": r, "uid": uid or f"{m}:{w}:{r - 1}",
             "verdict": verdict(m, w, r) if verdict else "holds"}
            for w in TWO_LETTERS for m in (F, B) for r in (1, 2, 3)]
    review = dict({"format": dsr.REVIEW_FORMAT, "registration_id": reg_id, "guard": "two-letter-review",
                   "words": list(words), "rows": rows[drop:]}, **over)
    path = tmp_path / "review.json"
    path.write_text(json.dumps(review, ensure_ascii=False), encoding="utf-8")
    return str(path)


def _decide(reg_path, out, review=None):
    return dsr.main(["--registration", reg_path, "--run", str(out)] + (["--review", review] if review else []))


def test_a_holdout_question_passes_only_when_every_rule_is_met(tmp_path, capsys):
    # The candidate finds every word; the baseline misses the words of every fifth manuscript.
    reg_path, reg_id, out = _decision_run(tmp_path, found=lambda cid, k: cid != A or k % 5 != 0)
    review = _review(tmp_path, reg_id)
    assert _decide(reg_path, out, review) == dsr.EXIT_PASS
    said = capsys.readouterr().out
    assert "== PASS" in said and all(rid in said for rid in ("words", "first-50", "time", "two-letter-review"))
    decision = json.loads((out / "decision.json").read_text(encoding="utf-8"))
    assert decision["decision"] == "PASS" and decision["failed"] == [] and decision["look"] == 1
    rules = {r["id"]: r for r in decision["rules"]}
    assert all(r["met"] for r in rules.values())
    # The cell is the harness's own paired estimate, recomputed with the registered seed and resamples.
    queries = {d["query_id"]: sr.Query(**d) for d in read_lines(out / "sample.jsonl")}
    done = {(o["config_id"], o["query_id"]): o for o in read_lines(out / "outcomes.jsonl")}
    paired = ss.summarize_paired([types.SimpleNamespace(config_id=A), types.SimpleNamespace(config_id=B)], done,
                                 queries, resamples=200, seed=11)[f"{B} - {A}"]["all"]["page_weighted"]
    assert rules["words"]["value"] == paired["lb95_one_sided"] > 0
    assert rules["words"]["estimate"] == paired["estimate"] == 0.2
    assert rules["time"]["by_searches"]["unrestricted"]["ratio"] == 1.0
    assert rules["two-letter-review"]["judgeable"] == {F: 9, B: 9}
    assert decision["rules"][3]["review"]["sha256"] == dsr.sha256_of(review)
    assert decision["inputs"]["outcomes.jsonl"] == dsr.sha256_of(str(out / "outcomes.jsonl"))


def test_a_decision_reports_the_searches_that_overran(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path)
    ranked = read_lines(out / "outcomes_ranked.jsonl")
    ranked[0].update(seconds=70.0, overrun=True)
    (out / "outcomes_ranked.jsonl").write_text("".join(json.dumps(o, ensure_ascii=False) + "\n" for o in ranked),
                                               encoding="utf-8")
    first = read_lines(out / "outcomes.jsonl")[0]
    dropped = [{"kind": "restricted", "config_id": first["config_id"], "query_id": first["query_id"],
                "seconds": 66.0, "limit_s": 65.0},
               {"kind": "ranked", "config_id": ranked[0]["config_id"], "query_id": ranked[0]["query_id"],
                "seconds": 71.0, "limit_s": 65.0}]
    (out / "overruns.jsonl").write_text("".join(json.dumps(r) + "\n" for r in dropped), encoding="utf-8")
    assert _decide(reg_path, out, _review(tmp_path, reg_id)) in (dsr.EXIT_PASS, dsr.EXIT_NOT_PASSED)
    assert "over the time limit (65 s): 2 dropped and rerun, 1 kept after a second overrun" in capsys.readouterr().out
    decision = json.loads((out / "decision.json").read_text(encoding="utf-8"))
    o = decision["overruns"]
    assert (o["dropped_and_rerun"], o["kept_after_second_overrun"], o["awaiting_rerun"], o["limit_s"]) == (2, 1, 0, 65.0)
    assert decision["inputs"]["overruns.jsonl"] == dsr.sha256_of(str(out / "overruns.jsonl"))


def test_a_holdout_question_not_passed_names_every_rule_that_failed(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(
        tmp_path,
        found=lambda cid, k: cid != B or k % 3 != 0,                          # the cell: B loses a third
        rank=lambda cid, k: 60 if cid == B and k % 2 == 0 else 0,           # the first page: half below 50
        seconds=lambda cid, searches: 2.0 if cid == B and searches == "unrestricted" else 1.0)
    review = _review(tmp_path, reg_id, verdict=lambda m, w, r: "lacks" if m == B else "holds")
    assert _decide(reg_path, out, review) == dsr.EXIT_NOT_PASSED
    assert "NOT PASSED: words, first-50, time, two-letter-review" in capsys.readouterr().out
    rules = {r["id"]: r for r in json.loads((out / "decision.json").read_text(encoding="utf-8"))["rules"]}
    assert rules["words"]["value"] < -0.01 and rules["first-50"]["value"] < -0.02
    # The time guard holds in each kind of search: restricted alike, unrestricted twice as slow.
    by = rules["time"]["by_searches"]
    assert (by["restricted"]["ratio"], by["unrestricted"]["ratio"], rules["time"]["value"]) == (1.0, 2.0, 2.0)
    assert rules["two-letter-review"]["share"] == {F: 1.0, B: 0.0} and rules["two-letter-review"]["value"] == -1.0


@pytest.mark.parametrize("review, said", [
    (None, "no scored review was given"),
    (dict(over={"registration_id": "0" * 16}), "registration_id"),
    (dict(uid="elsewhere"), "is not the run's row at that place"),
    (dict(drop=1), "not judged"),
    (dict(words=TWO_LETTERS[:2]), "its words are not the run's 3 words of 2 letters"),
    (dict(verdict=lambda m, w, r: "maybe"), "verdict must be one of"),
    (dict(verdict=lambda m, w, r: "holds" if r == 1 else "unjudgeable"), "below 6 judgeable rows"),
])
def test_a_review_guard_that_cannot_be_computed_fails(tmp_path, capsys, review, said):
    reg_path, reg_id, out = _decision_run(tmp_path)
    path = None if review is None else _review(tmp_path, reg_id, **{k: v for k, v in review.items() if k != "over"},
                                               **review.get("over", {}))
    assert _decide(reg_path, out, path) == dsr.EXIT_NOT_PASSED
    decision = json.loads((out / "decision.json").read_text(encoding="utf-8"))
    assert decision["failed"] == ["two-letter-review"]
    assert said in decision["rules"][3]["reason"] and said in capsys.readouterr().out


def test_a_decision_is_made_on_the_registered_complete_run_only(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path / "a")
    other = tmp_path / "other.json"
    other.write_text(json.dumps(_decision_registration(margin=0.02)), encoding="utf-8")
    assert _decide(str(other), out) == dsr.EXIT_REFUSED
    assert "not of this file" in capsys.readouterr().err
    reg_path, reg_id, out = _decision_run(tmp_path / "b", recorded=False)
    assert _decide(reg_path, out) == dsr.EXIT_REFUSED
    assert "not complete and recorded" in capsys.readouterr().err
    reg_path, reg_id, out = _decision_run(tmp_path / "c")
    lines = (out / "outcomes_ranked.jsonl").read_text(encoding="utf-8").splitlines()
    (out / "outcomes_ranked.jsonl").write_text("\n".join(lines[1:]) + "\n", encoding="utf-8")
    assert _decide(reg_path, out) == dsr.EXIT_REFUSED
    assert "the run is incomplete" in capsys.readouterr().err
    assert not any((tmp_path / d / "run" / "decision.json").exists() for d in "abc")


# --- the blind review: its sheet from the run, and its score -----------------------------------

def _with_snippets(out):
    """The run's unrestricted rows as the harness now keeps them, with Fuzzy and the candidate
    both returning one shared page, alike, as their first row for every word."""
    texts = {q["query_id"]: q["text"] for q in read_lines(out / "sample.jsonl")}
    ranked = read_lines(out / "outcomes_ranked.jsonl")
    for o in ranked:
        text = texts[o["query_id"]]
        if o["config_id"] in (F, B):
            o["top_uids"][0] = f"IE7_P000003_FL71:{text}"
        o["top_snippets"] = [f"line before\nthe line *{text}* here\nline after" for _u in o["top_uids"]]
        o["top_sys_ids"] = ["990000000000000007" for _u in o["top_uids"]]
        o["top_shelfmarks"] = ["T-S 0.1" for _u in o["top_uids"]]
    (out / "outcomes_ranked.jsonl").write_text("".join(json.dumps(o, ensure_ascii=False) + "\n" for o in ranked),
                                               encoding="utf-8")


def _sheet(tmp_path, reg_path, out, name="sheet"):
    assert srr.main(["sheet", "--registration", reg_path, "--run", str(out), "--out", str(tmp_path / name)]) == 0
    return tmp_path / name


def _sheet_rows(sheet_dir):
    import csv
    with open(sheet_dir / "sheet.csv", encoding="utf-8-sig", newline="") as fh:
        return list(csv.DictReader(fh))


def _write_sheet_rows(path, rows):
    import csv
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=srr.SHEET_COLUMNS)
        w.writeheader()
        w.writerows(rows)
    return str(path)


def _judged(sheet_dir, verdict, name="judged.csv"):
    """The sheet with its verdict column filled by *verdict(the item's key rows)*."""
    key = read_lines(sheet_dir / "key.jsonl")
    rows = _sheet_rows(sheet_dir)
    for row in rows:
        row["verdict"] = verdict([k for k in key if k["item"] == row["item"]])
    return _write_sheet_rows(sheet_dir / name, rows)


def _score(reg_path, sheet_dir, judged):
    return srr.main(["score", "--registration", reg_path, "--sheet-dir", str(sheet_dir), "--verdicts", judged])


def test_the_blind_sheet_names_no_configuration_and_its_key_does(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path)
    _with_snippets(out)
    sheet_dir = _sheet(tmp_path, reg_path, out)
    rows, key = _sheet_rows(sheet_dir), read_lines(sheet_dir / "key.jsonl")
    # Three words, three rows of each of the pair: 18 rows; the shared first row is one item per word.
    assert len(key) == 18 and len(rows) == 15
    assert list(rows[0]) == list(srr.SHEET_COLUMNS) and all(r["verdict"] == "" for r in rows)
    text = (sheet_dir / "sheet.csv").read_text(encoding="utf-8-sig")
    assert not any(cid in text for cid in (A, B, F)) and "rank" not in text
    shared = [r for r in rows if len([k for k in key if k["item"] == r["item"]]) == 2]
    assert len(shared) == 3 and all({k["mode"] for k in key if k["item"] == r["item"]} == {F, B} for r in shared)
    assert {(r["word"], r["matched"]) for r in shared} == {(w, w) for w in TWO_LETTERS}
    assert shared[0]["line"] == f"the line *{shared[0]['word']}* here"
    # The link names the page's volume too: a multi-volume manuscript numbers its pages per volume.
    assert shared[0]["page_link"].endswith("/browse?sys_id=990000000000000007&page=3&volume_ie=IE7")
    assert srr.uid_address("IE7_P000003_FL71") == (3, "IE7") and srr.uid_address("P3") == (None, None)
    word = TWO_LETTERS[0]
    assert sorted((k["mode"], k["rank"]) for k in key if k["word"] == word) == sorted(
        (m, r) for m in (F, B) for r in (1, 2, 3))
    meta = json.loads((sheet_dir / "sheet_meta.json").read_text(encoding="utf-8"))
    assert (meta["registration_id"], meta["guard"], meta["holdout_run"], meta["words"]) == (
        reg_id, "two-letter-review", True, sorted(TWO_LETTERS))
    # The order is the sheet seed's: the same seed gives the same sheet, another seed another order.
    assert _sheet_rows(_sheet(tmp_path, reg_path, out, "again")) == rows
    reg = json.loads(open(reg_path, encoding="utf-8").read())
    rule, run = srr.review_guard(reg), dsr.load_run(str(out), reg, reg_id)
    sheet = srr.build_sheet(rule, run)[0]
    assert [r["item"] for r in sheet] == [r["item"] for r in rows] and [r["line"] for r in sheet] == [
        r["line"] for r in rows]
    reseeded = srr.build_sheet(dict(rule, sheet_seed=6), run)[0]
    assert [r["line"] for r in reseeded] != [r["line"] for r in sheet]
    assert sorted(r["line"] for r in reseeded) == sorted(r["line"] for r in sheet)


def test_a_judged_sheet_is_scored_into_the_review_the_decision_reads(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path)
    _with_snippets(out)
    sheet_dir = _sheet(tmp_path, reg_path, out)

    def verdict(keys):          # the candidate's own rows 2 and 3, in the judges' own words
        if all(k["mode"] == B and k["rank"] == 3 for k in keys):
            return "Does not"
        if all(k["mode"] == B and k["rank"] == 2 for k in keys):
            return "cannot tell"
        return "holds"
    assert _score(reg_path, sheet_dir, _judged(sheet_dir, verdict)) == srr.EXIT_DONE
    review = json.loads((sheet_dir / "scored_review.json").read_text(encoding="utf-8"))
    assert review["format"] == dsr.REVIEW_FORMAT and review["registration_id"] == reg_id and len(review["rows"]) == 18
    got = {(r["word"], r["mode"], r["rank"]): r["verdict"] for r in review["rows"]}
    word = TWO_LETTERS[0]
    assert (got[(word, B, 3)], got[(word, B, 2)], got[(word, B, 1)]) == ("lacks", "unjudgeable", "holds")
    assert got[(word, F, 1)] == "holds"              # the shared item's verdict is both configurations'
    assert _decide(reg_path, out, str(sheet_dir / "scored_review.json")) == dsr.EXIT_NOT_PASSED
    rule = {r["id"]: r for r in json.loads((out / "decision.json").read_text(encoding="utf-8"))["rules"]}[
        "two-letter-review"]
    assert rule["judgeable"] == {F: 9, B: 6} and rule["share"] == {F: 1.0, B: 0.5} and rule["value"] == -0.5


def _spoil_word(rows):
    rows[0]["word"] = next(r["word"] for r in rows if r["word"] != rows[0]["word"])


@pytest.mark.parametrize("spoil, said", [
    (lambda rows: rows.pop(), "not judged"),
    (lambda rows: rows.append(dict(rows[0])), "judged twice"),
    (lambda rows: rows[0].update(verdict="maybe"), "is not one of holds, lacks, unjudgeable"),
    (lambda rows: rows[0].update(verdict=""), "is not one of holds, lacks, unjudgeable"),
    (lambda rows: rows[0].update(item="R9999"), "is not the sheet's"),
    (_spoil_word, "rows moved"),
])
def test_a_judged_sheet_that_cannot_be_scored_is_refused(tmp_path, capsys, spoil, said):
    reg_path, reg_id, out = _decision_run(tmp_path)
    _with_snippets(out)
    sheet_dir = _sheet(tmp_path, reg_path, out)
    rows = [dict(r, verdict="holds") for r in _sheet_rows(sheet_dir)]
    spoil(rows)
    assert _score(reg_path, sheet_dir, _write_sheet_rows(sheet_dir / "judged.csv", rows)) == srr.EXIT_REFUSED
    assert said in capsys.readouterr().err and not (sheet_dir / "scored_review.json").exists()


def test_a_sheet_is_scored_against_its_own_key_and_registration(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path)
    _with_snippets(out)
    sheet_dir = _sheet(tmp_path, reg_path, out)
    judged = _judged(sheet_dir, lambda keys: "holds")
    other = tmp_path / "other.json"
    other.write_text(json.dumps(_decision_registration(margin=0.02)), encoding="utf-8")
    assert _score(str(other), sheet_dir, judged) == srr.EXIT_REFUSED
    assert "not this guard's sheet" in capsys.readouterr().err
    key = read_lines(sheet_dir / "key.jsonl")
    key[0]["rank"], key[1]["rank"] = key[1]["rank"], key[0]["rank"]
    (sheet_dir / "key.jsonl").write_text("".join(json.dumps(k, ensure_ascii=False) + "\n" for k in key),
                                         encoding="utf-8")
    assert _score(reg_path, sheet_dir, judged) == srr.EXIT_REFUSED
    assert "not the key the sheet step wrote" in capsys.readouterr().err


def test_a_trial_sheet_is_drawn_as_the_registration_draws_it(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path)
    reg = json.loads(open(reg_path, encoding="utf-8").read())
    (out / "holdout.json").unlink()
    (out / "run.json").write_text(json.dumps({"definition": {"split": "tune", "seed": reg["seed"],
                                                             "rank_sample": reg["rank_sample"]}}), encoding="utf-8")
    sheet_dir = _sheet(tmp_path, reg_path, out)
    said = capsys.readouterr().out
    meta = json.loads((sheet_dir / "sheet_meta.json").read_text(encoding="utf-8"))
    assert meta["holdout_run"] is False and "not a holdout run" in said
    # The run's rows kept no snippet: the sheet says so, and pools by page alone.
    assert meta["rows_without_snippet"] == 18 and "no stored snippet" in said and meta["items"] == 18
    for definition, refusal in (({"split": "tune", "seed": 1, "rank_sample": reg["rank_sample"]}, "seed"),
                                ({"split": "holdout", "seed": reg["seed"], "rank_sample": reg["rank_sample"]},
                                 "no holdout.json")):
        (out / "run.json").write_text(json.dumps({"definition": definition}), encoding="utf-8")
        assert srr.main(["sheet", "--registration", reg_path, "--run", str(out), "--out", str(tmp_path / "x")]) \
            == srr.EXIT_REFUSED
        assert refusal in capsys.readouterr().err


# --- a rule is decided on its unrounded figure; secondary claims; the exact frozen code -----------

@pytest.mark.parametrize("offset, met", [(0.00004, True), (-0.00004, False)])
def test_a_paired_rule_is_decided_on_its_unrounded_bound(tmp_path, offset, met):
    # B misses each manuscript's rare word, weighted so the difference is -0.01 + offset in every
    # manuscript, hence in every resample: the bound is -0.01 + offset, which rounds to -0.01.
    w = (1 / (0.01 - offset) - 1) / 2
    reg = _decision_registration(cells=[{"id": "words", "pair": [A, B], "unit": "word", "searches": "restricted",
                                         "estimator": "occurrence_weighted", "rule": "lb95_one_sided >= -0.01"}])
    reg_path, reg_id, out = _decision_run(tmp_path, reg, found=lambda cid, k, slot: not (cid == B and slot == "rare"),
                                          weight=lambda slot: 1.0 if slot == "rare" else w)
    rule = {r["id"]: r for r in dsr.decide(ss.load_registration(reg_path)[0], reg_id, str(out))["rules"]}["words"]
    assert rule["met"] is met
    assert rule["value"] == -0.01 and rule["value_unrounded"] == pytest.approx(-0.01 + offset, abs=1e-9)


@pytest.mark.parametrize("offset, met", [(-0.00004, True), (0.00004, False)])
def test_a_time_rule_is_decided_on_its_unrounded_ratio(tmp_path, offset, met):
    reg_path, reg_id, out = _decision_run(tmp_path, seconds=lambda cid, searches: 1.25 + offset if cid == B else 1.0)
    rule = {r["id"]: r for r in dsr.decide(ss.load_registration(reg_path)[0], reg_id, str(out))["rules"]}["time"]
    assert rule["met"] is met
    assert rule["value"] == 1.25 and rule["value_unrounded"] == pytest.approx(1.25 + offset, abs=1e-9)
    assert rule["by_searches"]["restricted"]["ratio"] == 1.25


SECONDARY = [{"id": "better-than-maximum", "pair": [A, B], "unit": "word", "searches": "restricted",
              "estimator": "page_weighted", "rule": "lb95_one_sided > 0"},
             {"id": "better-than-fuzzy", "pair": [F, B], "unit": "word", "searches": "restricted",
              "estimator": "page_weighted", "rule": "lb95_one_sided > 0"}]


def test_the_secondary_claims_are_read_with_the_cells_checks():
    rules = ss.decision_rules(_decision_registration(secondary=SECONDARY))
    secondary = [r for r in rules if r["group"] == "secondary"]
    assert [r["id"] for r in secondary] == ["better-than-maximum", "better-than-fuzzy"]
    assert secondary[0]["threshold"] == 0.0 and secondary[0]["op"] == ">" and secondary[0]["seed"] == 11
    assert not any(r["group"] == "secondary" for r in ss.decision_rules(_decision_registration()))


@pytest.mark.parametrize("secondary, said", [
    ("Fuzzy-maxshort is better than Maximum", "secondary must be a list"),
    (["Fuzzy-maxshort is better than Maximum"], "every secondary needs an id"),
    ([dict(SECONDARY[0], kind="time", searches=["restricted"])], "kind 'time' is not one of paired"),
    ([dict(SECONDARY[0], id="words")], "share the id"),
    ([dict(SECONDARY[0], pair=[A, "exact"])], "pair must name two different configurations"),
    ([dict(SECONDARY[0], rule="lb95_one_sided <= 0")], "is not 'lb95_one_sided >= or >"),
    ([dict(SECONDARY[0], claim="better")], "unknown key(s) claim"),
])
def test_a_secondary_claim_the_harness_cannot_compute_is_refused(secondary, said):
    with pytest.raises(sr.HarnessError) as err:
        ss.decision_rules(_decision_registration(secondary=secondary))
    assert said in str(err.value)


def test_a_secondary_claim_is_computed_and_never_decides(tmp_path, capsys):
    # B finds every word; A misses every fifth manuscript's; F finds them all: B is better than A,
    # not better than F (the second claim fails), and the question still passes.
    reg = _decision_registration(secondary=SECONDARY)
    reg_path, reg_id, out = _decision_run(tmp_path, reg, found=lambda cid, k: cid != A or k % 5 != 0)
    assert _decide(reg_path, out, _review(tmp_path, reg_id)) == dsr.EXIT_PASS
    said = capsys.readouterr().out
    assert "== PASS" in said and "secondary, not decisive" in said
    assert said.index("secondary, not decisive") < said.index("better-than-maximum")
    decision = json.loads((out / "decision.json").read_text(encoding="utf-8"))
    assert decision["decision"] == "PASS" and decision["failed"] == []
    assert [r["id"] for r in decision["rules"]] == ["words", "first-50", "time", "two-letter-review"]
    claims = {r["id"]: r for r in decision["secondary"]}
    assert claims["better-than-maximum"]["met"] is True and claims["better-than-maximum"]["value"] > 0
    assert claims["better-than-fuzzy"]["met"] is False and claims["better-than-fuzzy"]["estimate"] == 0
    # The same run under a registration with no secondary claims: the same decision, none listed.
    plain = _decision_registration()
    reg_path, reg_id, out = _decision_run(tmp_path / "plain", plain, found=lambda cid, k: cid != A or k % 5 != 0)
    assert _decide(reg_path, out, _review(tmp_path / "plain", reg_id)) == dsr.EXIT_PASS
    assert json.loads((out / "decision.json").read_text(encoding="utf-8"))["secondary"] == []


def test_a_paired_rule_says_how_many_queries_an_error_left_out(tmp_path, capsys):
    reg_path, reg_id, out = _decision_run(tmp_path, error=lambda cid, k, slot: "boom" if cid == B and k < 3
                                          and slot == "mid" else None)
    _decide(reg_path, out, _review(tmp_path, reg_id))
    said = capsys.readouterr().out
    line = next(x for x in said.splitlines() if x.startswith("words "))
    assert "3 queries left out (an error in either configuration)" in line
    rules = {r["id"]: r for r in json.loads((out / "decision.json").read_text(encoding="utf-8"))["rules"]}
    assert rules["words"]["left_out_for_errors"] == 3 and rules["words"]["n_queries"] == 117


def test_a_decision_and_a_review_run_only_on_the_exact_frozen_code(tmp_path, capsys, monkeypatch):
    reg_path, reg_id, out = _decision_run(tmp_path)
    _with_snippets(out)
    review = _review(tmp_path, reg_id)
    sheet = _sheet(tmp_path, reg_path, out)
    judged = _judged(sheet, lambda keys: "holds")
    monkeypatch.setattr(cli, "changed_tracked_files", lambda repo=cli.ROOT: ["scripts/decide_search_recall.py"])
    for step in (lambda: _decide(reg_path, out, review),
                 lambda: srr.main(["sheet", "--registration", reg_path, "--run", str(out), "--out",
                                   str(tmp_path / "sheet2")]),
                 lambda: _score(reg_path, sheet, judged)):
        assert step() == 2
        assert "tracked files have changes: scripts/decide_search_recall.py" in capsys.readouterr().err
    assert not (tmp_path / "sheet2").exists() and not (sheet / "scored_review.json").exists()
    assert not (out / "decision.json").exists()
    # The checkout at another commit than the frozen one: refused, naming both.
    monkeypatch.setattr(cli, "changed_tracked_files", lambda repo=cli.ROOT: [])
    monkeypatch.setattr(cli, "head_commit", lambda repo=cli.ROOT: "e" * 40)
    for step in (lambda: _decide(reg_path, out, review), lambda: _score(reg_path, sheet, judged)):
        assert step() == 2
        assert f"this checkout is at {'e' * 40}, not freeze.dev_commit" in capsys.readouterr().err
    # A trial sheet from a tune run is a tune run's: not held to the freeze.
    monkeypatch.setattr(cli, "changed_tracked_files", lambda repo=cli.ROOT: ["scripts/decide_search_recall.py"])
    (out / "holdout.json").unlink()
    (out / "run.json").write_text(json.dumps({"definition": {"split": "tune", "seed": 11, "rank_sample": 160}}),
                                  encoding="utf-8")
    assert srr.main(["sheet", "--registration", reg_path, "--run", str(out), "--out", str(tmp_path / "trial")]) == 0
