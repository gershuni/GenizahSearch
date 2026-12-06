# -*- coding: utf-8 -*-
"""The search recall harness (scripts/search_recall.py, scripts/search_recall_stats.py,
scripts/measure_search_recall.py) on a tiny index built by the real Indexer and tiny FGP / PGP
sidecars built here -- never the real data, which only a machine with the full index and
sidecars has."""
import json
import os
import sqlite3
import types
from collections import Counter
from unittest.mock import patch

import pytest

tantivy = pytest.importorskip("tantivy")

from scripts import measure_search_recall as cli  # noqa: E402
from scripts import search_recall as sr  # noqa: E402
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
    assert set(summary["configs"]) == {"exact", "variants-p30x1", "fuzzy-p30x2"}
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
    ranked = summary["configs"]["fuzzy-p30x2"]["ranked"]
    assert ranked["n"] == 3 and sum(ranked["words"]["causes"].values()) + sum(ranked["phrases"]["causes"].values()) == 3
    assert "fuzzy-p30x2 - exact" in summary["paired"]
    assert summary["holdout_slices_afforded"]["slice_pages"] == ss.SLICE_PAGES
    # The unweighted paired dump is the paired analysis script's own format.
    from scripts import analyze_paired_outcomes as apo
    dump = apo.load(str(out / "paired_restricted.jsonl"))
    res = apo.analyze(dump["fuzzy-p30x2"], dump["exact"], k=1, margin=0.03, resamples=50, seed=1, min_stratum_n=1)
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


def _register(tmp_path, gold_hash, name="r1", **over):
    reg = dict({"question": "Is Fuzzy no worse than Exact?", "configs": ["exact", "variants-p30x1", "fuzzy-p30x2"],
                "metric": "page_weighted restricted recall", "margin": 0.03, "cells": [], "seed": sr.DEFAULT_SEED,
                "slice": 0, "slice_pages": 2, "gold_hash": gold_hash, "rank_sample": 0}, **over)
    path = tmp_path / f"{name}.json"
    path.write_text(json.dumps(reg), encoding="utf-8")
    return str(path)


def test_the_holdout_is_registered_ledgered_and_looked_at_once(world, tmp_path):
    dev = tmp_path / "dev"
    assert run_cli(world, dev, "--rank-sample", "0") == cli.EXIT_COMPLETE
    gold_hash = json.loads((dev / "summary.json").read_text(encoding="utf-8"))["gold_hash"]
    ledger = tmp_path / "ledger.jsonl"
    r1 = _register(tmp_path, gold_hash)

    def holdout(out, *extra):
        return run_cli(world, tmp_path / out, "--split", "holdout", "--ledger", str(ledger), *extra, defaults=False)

    # Refused without a registration, before anything is written.
    assert holdout("h0") == cli.EXIT_REFUSED and not (tmp_path / "h0" / "run.json").exists()
    # Refused when an argument differs from the registration.
    assert holdout("h1", "--registration", r1, "--seed", "7") == cli.EXIT_REFUSED
    assert holdout("h1", "--registration", r1, "--modes", "exact") == cli.EXIT_REFUSED
    assert holdout("h1", "--registration", _register(tmp_path, "0" * 64, "bad")) == cli.EXIT_REFUSED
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
    r2 = _register(tmp_path, gold_hash, "r2", slice_pages=3)
    assert holdout("h3", "--registration", r2) == cli.EXIT_REFUSED
    assert holdout("h3b", "--registration", r2, "--another-look") == cli.EXIT_COMPLETE
    assert json.loads((tmp_path / "h3b" / "summary.json").read_text(encoding="utf-8"))["holdout"]["look"] == 2
    # A slice no run has touched is a first look.
    assert holdout("h4", "--registration", _register(tmp_path, gold_hash, "r3", slice_pages=1, slice=4)) \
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
    ledger, r1 = tmp_path / "ledger.jsonl", _register(tmp_path, gold_hash)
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
