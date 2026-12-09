"""scripts/measure_offers_vs_editions.py: the queries it draws, how it judges a row, the three
one-word-dropped policies, the measures and the suggested order. The searches themselves need the
real index with its editions and passage index; the run is described in the script."""
import os
import sys
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import measure_offers_vs_editions as mo  # noqa: E402


def test_a_phrase_never_crosses_an_excluded_word_or_a_part_break():
    seq = ["אב", "גד", None, "הו", "זח", "טי", None, "כל"]
    assert mo.spans(seq, 2, 2) == [(0, 2), (3, 2), (4, 2)]
    assert mo.spans(seq, 3, 3) == [(3, 3)]


def test_a_passage_needs_its_letters():
    seq = ["אבג"] * 12
    assert mo.spans(seq, 8, 10, min_letters=40) == []          # 30 letters at most
    seq = ["אבגדה"] * 12
    got = mo.spans(seq, 8, 10, min_letters=40)
    assert (0, 8) in got and (2, 10) in got and all(8 <= n <= 10 for _i, n in got)


def _world():
    pages = {f"99{k:016d}": [f"P{k}a", f"P{k}b"] for k in range(30)}
    seqs = {}
    for k in range(30):
        seqs[f"P{k}a"] = ["שלום", "רב", "לך", None, "אחי", "היקר", "מאד", "כאן", "בעיר", "הזאת", "היום", "בבוקר",
                          "בשעה", "טובה", "ומבורכת"]
        seqs[f"P{k}b"] = ["ועוד", "דבר"]
    return pages, seqs


def test_one_query_per_manuscript_per_length_drawn_by_seed():
    pages, seqs = _world()
    counts = Counter()
    qs = mo.draw_queries(pages, seqs, lambda w: 5, seed=1, per_length=4, counts=counts)
    again = mo.draw_queries(pages, seqs, lambda w: 5, seed=1, per_length=4, counts=Counter())
    assert qs == again
    by_len = Counter(q["length"] for q in qs)
    assert by_len == {"2": 4, "3": 4, "5": 4, "8-10": 4}
    for label in ("2", "3", "5", "8-10"):
        ms = [q["sys_id"] for q in qs if q["length"] == label]
        assert len(ms) == len(set(ms))
    for q in qs:
        assert len(q["text"].split()) == q["words"]
        assert "שלום רב לך אחי" not in q["text"]                # never across the excluded word
    assert all(q["words"] >= 8 and sum(len(w) for w in q["text"].split()) >= 40
               for q in qs if q["length"] == "8-10")


def test_a_phrase_of_frequent_words_only_is_skipped_and_counted():
    pages, seqs = _world()
    frequent = {"ועוד", "דבר"}
    counts = Counter()
    qs = mo.draw_queries(pages, seqs, lambda w: 5000 if w in frequent else 5, seed=3, per_length=30, counts=counts)
    assert all(q["text"] != "ועוד דבר" for q in qs)
    assert counts["phrases_skipped_frequent_2"] >= 1


def test_the_judge():
    letters = {"U1": 100, "U2": 30}
    judge = mo.make_judge({"S1"}, letters, lambda uid: 100)
    assert judge("S1", "anything") is True                    # its manuscript holds the phrase
    assert judge("S2", "U1") is False                         # an edition covering the page, without it
    assert judge("S2", "U2") is None                          # the edition covers 30%: not judged
    assert judge("S2", "U9") is None                          # no edition on that page


def _o(n, truth_found, top=(), seconds=1.0, error=None):
    return {"n": n, "truth_found": list(truth_found), "recall": len(truth_found) / 2, "top": list(top),
            "seconds": seconds, "interrupted": False, "capped": False, "error": error, "v07_rows_left_out": 0}


def test_the_three_one_word_dropped_policies():
    versions = [_o(0, []), _o(500, ["A"]), _o(7, ["A", "B"]), _o(3, [])]
    got = mo.drop_policies(versions)
    assert got["drop_best"]["truth_found"] == ["A", "B"]
    assert got["drop_most_rows"]["n"] == 500
    assert got["drop_fewest_rows"]["n"] == 3 and got["drop_fewest_rows"]["truth_found"] == []
    assert all(v["seconds"] == 4.0 for v in got.values())      # all versions run to choose
    none = mo.drop_policies([_o(0, []), _o(0, [])])
    assert none["drop_fewest_rows"]["n"] == 0 and none["drop_fewest_rows"]["truth_found"] == []


def _result(qid, exact, **offers):
    return {"query_id": qid, "length": "3", "words": 3, "truth": ["A", "B"], "own_in_truth": True,
            "offers": dict({"exact": exact, "drop_versions": []}, **offers)}


def test_rescue_counts_only_the_queries_exact_answers_with_nothing_true():
    results = [
        _result("q1", _o(2, ["A"], [True, False]), fuzzy=_o(9, ["A", "B"], [True, True, False])),
        _result("q2", _o(0, []), fuzzy=_o(5, ["B"], [True, None, False, False])),
        _result("q3", _o(4, [], [False]), fuzzy=_o(4, [], [False, False])),
    ]
    agg = mo.aggregate(results)["3"]
    assert agg["exact_finds_no_truth"] == 2
    f = agg["offers"]["fuzzy"]
    assert f["rescue"] == {"k": 1, "n": 2, "value": 0.5}
    assert f["precision_at_10"] == {"k": 3, "n": 8, "value": 0.375}          # None is not judged
    assert f["precision_at_10_rescued"] == {"k": 1, "n": 3, "value": 0.333}
    assert f["rows_not_judged_top50"]["k"] == 1
    assert agg["offers"]["exact"]["rescue"] is None


def test_an_error_is_never_a_miss():
    results = [_result("q1", _o(0, []), fuzzy=_o(0, [], error="boom")),
               _result("q2", _o(0, []), fuzzy=_o(3, ["A"], [True]))]
    f = mo.aggregate(results)["3"]["offers"]["fuzzy"]
    assert f["errors"] == 1 and f["rescue"] == {"k": 1, "n": 1, "value": 1.0}


def test_the_suggested_order():
    def t(rescue, p10):
        return {"rescue": {"k": 1, "n": 10, "value": rescue},
                "precision_at_10_rescued": {"k": 1, "n": 1, "value": p10}}
    table = {"exact": {"rescue": None}, "fuzzy": t(0.6, 0.7), "variants": t(0.3, 0.9),
             "variants_extended": t(0.8, 0.2), "drop_most_rows": t(0.9, 0.9), "drop_fewest_rows": t(0.5, 0.6)}
    order = mo.suggested_order(table)
    assert [o["offer"] for o in order] == ["fuzzy", "drop_fewest_rows", "variants", "variants_extended"]
    assert [o["noisy"] for o in order] == [False, False, False, True]


def test_the_run_order_alternates_the_lengths():
    qs = [{"length": label, "query_id": f"{label}{k}"} for label in ("2", "3", "5", "8-10") for k in range(2)]
    assert [q["query_id"] for q in mo.interleave(qs)] == ["20", "30", "50", "8-100", "21", "31", "51", "8-101"]


class _FakeSearcher:
    """Searches that return what each test sets, recording what was asked."""

    def __init__(self, truth_found):
        self.truth_found = truth_found
        self.calls = []

    def search(self, cfg, text, restrict, *, sources="automatic", gap=0):
        self.calls.append((sources, text))
        if sources == "editions":
            return self.truth_found
        return {"rows": [], "seconds": 0.0, "interrupted": False, "capped": False, "left_out": False,
                "error": None, "v07": 0}

    def htr_letters(self, uid):
        return 100


def _truth(**flags):
    out = {"rows": [("S1", "U1")], "seconds": 0.1, "interrupted": False, "capped": False, "left_out": False,
           "error": None, "v07": 0}
    out.update(flags)
    return out


def _query():
    return {"query_id": "S1#U1#3", "length": "3", "words": 3, "text": "אב גד הו", "sys_id": "S1", "page_uid": "U1"}


def _configs():
    return {name: object() for name in ("exact",) + mo.WORD_OFFERS + ("variants_maximum",)}


def test_an_unfinished_truth_search_gives_no_truth_and_runs_no_offer():
    for flags, status in (({"interrupted": True}, ["interrupted"]), ({"capped": True}, ["capped"]),
                          ({"left_out": True}, ["left_out"]), ({"error": "boom"}, ["error: boom"])):
        s = _FakeSearcher(_truth(**flags))
        r = mo.measure_query(s, _query(), {"S1"}, {}, _configs(), with_maximum=False)
        assert r["truth_complete"] is False and r["truth_status"] == status and r["offers"] == {}
        assert [c[0] for c in s.calls] == ["editions"]                  # no offer ran
    s = _FakeSearcher(_truth())
    r = mo.measure_query(s, _query(), {"S1"}, {}, _configs(), with_maximum=False)
    assert r["truth_complete"] is True and "exact" in r["offers"] and len(s.calls) > 1


def test_an_unfinished_truth_is_left_out_and_retried():
    ok = {"query_id": "a", "length": "3", "truth": ["S1"], "truth_complete": True}
    old = {"query_id": "b", "length": "3", "truth": ["S1"]}            # written before the flag existed
    bad = {"query_id": "c", "length": "3", "truth": [], "truth_complete": False, "truth_status": ["capped"]}
    retried = dict(bad, truth=["S2"], truth_complete=True)
    assert [r["query_id"] for r in mo.complete([ok, old, bad])] == ["a", "b"]
    assert [r["query_id"] for r in mo.complete([ok, old, bad, retried])] == ["a", "b", "c"]
    assert mo.latest([ok, bad, retried])[-1]["truth"] == ["S2"]


def test_parallels_gets_its_time_limit_as_the_checkpoint_and_a_partial_result_is_a_stop(monkeypatch):
    import shared.passage_parallels as pp

    seen = {}

    class FakePassageSearcher:
        def __init__(self, **kwargs):
            pass

        def search_composition_logic(self, **kwargs):
            seen.update(kwargs)
            return {"main": [{"raw_header": "990000000000000001_IE1_P1_FL1", "uid": "U1"}], "partial": True}

    monkeypatch.setattr(pp, "PassageSearcher", FakePassageSearcher)
    s = object.__new__(mo.Searcher)
    s.passage_index, s.engine, s.timeout = None, None, 60.0
    got = s.passage("טקסט", {"990000000000000001"}, "normal")
    assert callable(seen.get("checkpoint")) and "progress_callback" not in seen
    assert got["interrupted"] is True and got["rows"] == [("990000000000000001", "U1")]
