"""The chunk method of Composition Search under COMPOSITION_PHRASE_CANDIDATES_ENABLED.

With the switch off, each chunk reads the first 50 documents holding its words anywhere,
in BM25 order, and calls it common when more than ``max_freq`` documents hold the words.
With it on:

- the candidates are the pages holding every word (every spelling the verifier accepts),
  with the pages that hold them as a near phrase ranked first, read down the ranking within
  a budget, so a phrase page past rank 50 is found and a page with any number of bracket
  tokens between two words stays a candidate;
- ``max_freq`` counts the distinct pages where the verified phrase is found (a page's
  copies once; a match across a page break on the page where it starts);
- a chunk whose candidates are not all read before it is classified leaves its pages in the
  results and marks the run partial;
- a row is filtered as common only when every chunk that matched it is common.
"""
import gc
import math
import time

import pytest

pytest.importorskip("tantivy")

import shared.composition_phrase as cp  # noqa: E402
from shared.config import Config  # noqa: E402
from shared.search_engine import consume_last_search_cutoff  # noqa: E402
from tests import composition_phrase_fixture as fx  # noqa: E402

SWITCH = "COMPOSITION_PHRASE_CANDIDATES_ENABLED"
TEXT = "ברוך אתה מלך"
NEVER = 10 ** 9


@pytest.fixture
def switch_on(monkeypatch):
    monkeypatch.setenv(SWITCH, "1")


@pytest.fixture
def switch_off(monkeypatch):
    monkeypatch.delenv(SWITCH, raising=False)


def _engine(tmp_path_factory, name, docs, **kw):
    return fx.build_engine(tmp_path_factory.mktemp(name), docs, **kw)


def search(engine, text, mode, max_freq=NEVER, chunk=3, **kw):
    kw.setdefault("corpus_scope", "genizah")
    return engine.search_composition_logic(text, chunk, max_freq, mode, **kw)


def rows(res):
    """{uid: filter reason ('' in the main results)}."""
    out = {r["uid"]: "" for r in res["main"]}
    out.update({r["uid"]: r["filter_reason"] for r in res["filtered"]})
    return out


# Every word of TEXT four times, two of them never within a near-phrase distance: such a page
# outranks a phrase page in BM25 order.
DECOY = " qq qq qq qq qq ".join(" ".join([w] * 4) for w in TEXT.split())


def _decoys(n):
    return [fx.page(f"dec{i}", DECOY, sid=f"9910{i:04d}") for i in range(n)]


# --- a) a phrase page beyond rank 50 ------------------------------------------------

@pytest.fixture(scope="module")
def deep(tmp_path_factory):
    docs = _decoys(60) + [
        fx.page("p_exact", "פתח ברוך אתה מלך סוף", sid="99000001"),
        fx.page("p_var", "פתח ברוך התה מלך סוף", sid="99000002"),     # a Variants spelling
        fx.page("p_fz", "פתח ברוך יותה מלך סוף", sid="99000003"),     # a maximum-level spelling
    ]
    eng = _engine(tmp_path_factory, "deep", docs)
    yield eng
    eng = None
    gc.collect()


@pytest.mark.parametrize("mode,page", [("literal", "p_exact"), ("variants", "p_var"), ("fuzzy", "p_fz")])
def test_a_phrase_page_past_rank_fifty_is_found(deep, switch_on, mode, page):
    assert page in rows(search(deep, TEXT, mode))


# Variants is not here: the old query finds a rare spelling's page by its weight alone.
@pytest.mark.parametrize("mode,page", [("literal", "p_exact"), ("fuzzy", "p_fz")])
def test_switch_off_still_reads_fifty_documents(deep, switch_off, mode, page):
    assert page not in rows(search(deep, TEXT, mode))


def test_the_ranking_clause_failing_changes_nothing(deep, switch_on, monkeypatch):
    expected = rows(search(deep, TEXT, "variants"))

    def refuse(*a, **k):
        raise ValueError("regex too large")
    monkeypatch.setattr(cp, "_regex_pair", refuse)
    assert rows(search(deep, TEXT, "variants")) == expected


def test_switch_off_never_enters_the_new_path(deep, switch_off, monkeypatch):
    def boom(*a, **k):
        raise AssertionError("the phrase-candidates path ran with the switch off")
    monkeypatch.setattr(cp, "collect_chunk", boom)
    for mode in ("literal", "variants", "fuzzy"):
        search(deep, TEXT, mode, max_freq=3)


# --- b) bracket tokens between two words (no fixed phrase slop covers them) ---------

PAIR = "אהרן כהן גדול"


@pytest.fixture(scope="module")
def brackets(tmp_path_factory):
    docs = [
        fx.page("b_exact", "אהרן [ ] [ ] כהן גדול", sid="99000011"),
        fx.page("b_var", "ההרן [ ] [ ] כהן גדול", sid="99000012"),
        fx.page("b_fz", "ארירן [ ] [ ] כהן גדול", sid="99000013"),
        fx.page("x1", "סוף הדף אהרן", sid="99000014"),
        fx.page("x2", "[ ] [ ] כהן גדול ועוד", sid="99000014"),
        fx.aggregate("sys:99000014", "system", [("x1", "סוף הדף אהרן"), ("x2", "[ ] [ ] כהן גדול ועוד")],
                     sid="99000014"),
    ]
    eng = _engine(tmp_path_factory, "brackets", docs)
    yield eng
    eng = None
    gc.collect()


@pytest.mark.parametrize("mode,pages", [("literal", {"b_exact"}), ("variants", {"b_exact", "b_var"}),
                                        ("fuzzy", {"b_exact", "b_var", "b_fz"})])
def test_bracket_tokens_between_words_stay_candidates(brackets, switch_on, mode, pages):
    found = search(brackets, PAIR, mode)
    assert pages <= set(rows(found))
    crossing = [r for r in found["main"] if r["uid"] == "sys:99000014"]
    assert crossing and crossing[0]["match_page_uid"] == "x1"


# --- c) a superset of what the switch-off search finds ------------------------------

@pytest.fixture(scope="module")
def golden_engine(tmp_path_factory):
    eng = fx.build_engine(tmp_path_factory.mktemp("superset"), fx.golden_docs(), browse=fx.GOLDEN_BROWSE)
    yield eng
    eng = None
    gc.collect()


@pytest.mark.parametrize("text", sorted(fx.TEXTS))
@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_every_row_found_with_the_switch_off_is_found_with_it_on(golden_engine, monkeypatch, text, mode):
    monkeypatch.delenv(SWITCH, raising=False)
    off = set(rows(search(golden_engine, fx.TEXTS[text], mode)))
    monkeypatch.setenv(SWITCH, "1")
    res = search(golden_engine, fx.TEXTS[text], mode)
    assert not res["partial"] or mode == "fuzzy"      # Fuzzy's 8,000-spelling cut, as off
    assert off <= set(rows(res))


# --- d) max_freq counts distinct pages holding the phrase ---------------------------

def _phrase_pages(n, prefix="ph", copies=("V0.8",)):
    return [fx.page(f"{prefix}{i}", "פתח ברוך אתה מלך סוף", sid=f"9920{i:04d}", source=src)
            for i in range(n) for src in copies]


@pytest.fixture(scope="module")
def cooccur(tmp_path_factory):
    eng = _engine(tmp_path_factory, "cooccur", _decoys(30) + _phrase_pages(3))
    yield eng
    eng = None
    gc.collect()


def test_switch_off_counts_documents_holding_the_words(cooccur, switch_off):
    found = rows(search(cooccur, TEXT, "literal", max_freq=10))
    assert {found[f"ph{i}"] for i in range(3)} == {"high_frequency"}


def test_switch_on_counts_pages_holding_the_phrase(cooccur, switch_on):
    found = rows(search(cooccur, TEXT, "literal", max_freq=10))
    assert {found[f"ph{i}"] for i in range(3)} == {""}


def test_a_phrase_on_more_pages_than_max_freq_is_common(tmp_path_factory, switch_on):
    eng = _engine(tmp_path_factory, "twelve", _phrase_pages(12))
    found = rows(search(eng, TEXT, "literal", max_freq=10))
    # Reading stops at the eleventh page: the chunk is common, its other pages not needed.
    assert set(found.values()) == {"high_frequency"} and len(found) == 11


def test_two_copies_of_a_page_count_once(tmp_path_factory, switch_on):
    eng = _engine(tmp_path_factory, "copies", _phrase_pages(3, copies=("V0.8", "V0.7")))
    res = search(eng, TEXT, "literal", max_freq=3)
    assert set(rows(res).values()) == {""} and not res["partial"]


# --- e) the read budget lets the filter fire at the top of its range ----------------

def test_read_budget_covers_every_copy_of_max_freq_plus_one_pages():
    assert cp.read_budget(1000) >= 2 * 1001
    assert cp.read_budget(math.inf) == Config.COMPOSITION_CHUNK_READ_BUDGET
    assert cp.read_budget(None) == Config.COMPOSITION_CHUNK_READ_BUDGET
    assert cp.read_budget(10 ** 12) == Config.COMPOSITION_CHUNK_READ_CAP


def test_frequent_is_decided_within_the_budget_with_two_copies_a_page(tmp_path_factory, switch_on,
                                                                        monkeypatch):
    monkeypatch.setattr(Config, "COMPOSITION_CHUNK_READ_BUDGET", 2)
    eng = _engine(tmp_path_factory, "budget", _phrase_pages(5, copies=("V0.8", "V0.7")))
    res = search(eng, TEXT, "literal", max_freq=4)      # budget 10: five pages, ten documents
    assert set(rows(res).values()) == {"high_frequency"} and not res["partial"]


# --- f) a chunk not classified within its budget ------------------------------------

def test_an_undetermined_chunk_keeps_its_pages_and_marks_the_run_partial(tmp_path_factory, switch_on,
                                                                           monkeypatch):
    monkeypatch.setattr(Config, "COMPOSITION_CHUNK_READ_BUDGET", 3)
    eng = _engine(tmp_path_factory, "undetermined", _decoys(10) + _phrase_pages(2))
    consume_last_search_cutoff()
    res = search(eng, TEXT, "literal", max_freq=4)       # budget 10 of 12 candidates
    assert rows(res) == {"ph0": "", "ph1": ""}
    assert res["partial"] and res["capped"] and not res["cancelled"]
    assert consume_last_search_cutoff()["capped"]


def test_too_many_crossing_candidates_mark_the_run_partial(tmp_path_factory, switch_on, monkeypatch):
    monkeypatch.setattr(Config, "COMPOSITION_CROSSING_READ_BUDGET", 0)
    docs = _phrase_pages(2) + [fx.aggregate("sys:99300001", "system", [("q1", "פתח ברוך אתה"), ("q2", "מלך סוף")],
                                            sid="99300001")]
    res = search(_engine(tmp_path_factory, "crossing_budget", docs), TEXT, "literal", max_freq=4)
    assert rows(res) == {"ph0": "", "ph1": ""} and res["partial"] and res["capped"]


# --- g) a crossing counts once, on the page where it starts -------------------------

LONG = "אמר רבי שמעון"


@pytest.fixture(scope="module")
def crossings(tmp_path_factory):
    p1, p2 = "פתח אמר רבי שמעון ועוד אמר רבי", "שמעון בן יוחאי"
    docs = [fx.page("c1", p1, sid="99400001"), fx.page("c2", p2, sid="99400001"),
            fx.page("c1", p1, sid="99400001", source="V0.7"), fx.page("c2", p2, sid="99400001", source="V0.7")]
    for scope, uid in (("system", "sys:99400001"), ("part", "part:4")):
        for src in ("V0.8", "V0.7"):
            docs.append(fx.aggregate(uid, scope, [("c1", p1), ("c2", p2)], sid="99400001", source=src))
    eng = _engine(tmp_path_factory, "crossings", docs)
    yield eng
    eng = None
    gc.collect()


def test_one_crossing_in_many_documents_is_one_page(crossings, switch_on):
    found = rows(search(crossings, LONG, "literal", max_freq=1))
    assert found == {"c1": "", "sys:99400001": "", "part:4": ""}


def test_the_crossing_page_is_counted(crossings, switch_on):
    found = rows(search(crossings, LONG, "literal", max_freq=0))
    assert set(found.values()) == {"high_frequency"}


OVERLAP = "אמר רבי אמר"


@pytest.fixture(scope="module")
def overlapping(tmp_path_factory):
    pages = [("o1", "אמר רבי"), ("o2", "אמר רבי"), ("o3", "אמר")]
    docs = [fx.page(u, t, sid="99500001") for u, t in pages]
    docs.append(fx.aggregate("sys:99500001", "system", pages, sid="99500001"))
    eng = _engine(tmp_path_factory, "overlapping", docs)
    yield eng
    eng = None
    gc.collect()


def test_overlapping_crossings_each_count_on_their_own_page(overlapping, switch_on):
    res = search(overlapping, OVERLAP, "literal", max_freq=1)
    assert rows(res) == {"sys:99500001": "high_frequency"}
    row = res["filtered"][0]
    assert len(row["chunk_hits"]) == 2


def test_overlapping_crossings_keep_their_own_spans(overlapping, switch_on):
    res = search(overlapping, OVERLAP, "literal")
    row = res["main"][0]
    snippets = sorted(hit[3] for hit in row["chunk_hits"])
    assert snippets == ["*אמר רבי\nאמר* רבי\nאמר", "אמר רבי\n*אמר רבי\nאמר*"]


# --- a row is common only when every chunk that matched it is common ---------------

def test_a_row_with_one_rare_chunk_stays_in_the_results(tmp_path_factory, monkeypatch):
    docs = _phrase_pages(12) + [fx.page("target", "ברוך אתה מלך העולם זה", sid="99600001")]
    eng = _engine(tmp_path_factory, "rare_chunk", docs)
    text = "ברוך אתה מלך העולם זה"
    monkeypatch.delenv(SWITCH, raising=False)
    assert rows(search(eng, text, "literal", max_freq=10))["target"] == "high_frequency"
    monkeypatch.setenv(SWITCH, "1")
    found = rows(search(eng, text, "literal", max_freq=10))
    assert found["target"] == "" and found["ph0"] == "high_frequency"


# --- My Library ----------------------------------------------------------------------

def test_my_library_reads_past_fifty_files(tmp_path_factory, monkeypatch):
    # The phrase away from the file's first and last words (My Library also searches those).
    filler = " ".join(["פתח"] * 12)
    local = [fx.page(f"l{i}", DECOY) for i in range(60)]
    local.append(fx.page("l_phrase", f"{filler} ברוך אתה מלך {filler}"))
    eng = _engine(tmp_path_factory, "local", [fx.page("g", "אחר")], local_docs=local)
    monkeypatch.delenv(SWITCH, raising=False)
    assert "l_phrase" not in rows(search(eng, TEXT, "literal", corpus_scope="local"))
    monkeypatch.setenv(SWITCH, "1")
    assert "l_phrase" in rows(search(eng, TEXT, "literal", corpus_scope="local"))


# --- within chosen manuscripts --------------------------------------------------------

def test_a_restricted_search_reads_only_the_chosen_manuscripts_pages(golden_engine, switch_on):
    res = search(golden_engine, fx.TEXT_LONG, "literal", restrict_sys_ids={fx.RESTRICT_SID})
    assert rows(res) == {"rs1": ""} and not res["partial"]


# --- the search budget and interruptions -----------------------------------------------

class _SlowVerify:
    """A chunk's verifier that takes *delay* seconds a call and honours the search budget,
    as a generated pattern does; counts its calls."""

    def __init__(self, real, delay, calls):
        self.real, self.delay, self.calls, self.pattern = real, delay, calls, real.pattern

    def search(self, text, pos=0, *args):
        from shared import search_regex
        self.calls.append(1)
        time.sleep(self.delay)
        search_regex._check_deadline()
        return self.real.search(text, pos)


@pytest.mark.parametrize("switch", [None, "1"])
def test_a_composition_search_stops_at_the_search_budget(tmp_path_factory, monkeypatch, switch):
    from shared.search_regex import SearchBudgetExceeded
    if switch is None:
        monkeypatch.delenv(SWITCH, raising=False)
    else:
        monkeypatch.setenv(SWITCH, switch)
    monkeypatch.setenv("GENIZAH_SEARCH_BUDGET_SECONDS", "0.3")
    eng = _engine(tmp_path_factory, f"budget_{switch}", _phrase_pages(30))
    calls = []
    real_build = eng.build_regex_pattern
    monkeypatch.setattr(eng, "build_regex_pattern",
                        lambda *a, **k: _SlowVerify(real_build(*a, **k), 0.05, calls))
    with pytest.raises(SearchBudgetExceeded):
        search(eng, TEXT, "literal")
    assert len(calls) < 30


def _stop_on_call(n):
    calls = []

    def progress(*_args):
        calls.append(1)
        if len(calls) >= n:
            raise InterruptedError("Search cancelled")
    return progress


def test_a_stop_in_the_candidate_loop_keeps_the_pages_already_verified(tmp_path_factory, switch_on,
                                                                       monkeypatch):
    monkeypatch.setattr(cp, "_PROGRESS_TICK_SECONDS", 0)
    eng = _engine(tmp_path_factory, "stop_pages", _phrase_pages(6))
    # Call 1 opens the chunk; calls 2, 3 and 4 come before the first three candidates.
    res = search(eng, TEXT, "literal", max_freq=4, progress_callback=_stop_on_call(4))
    assert res["partial"] and res["cancelled"]
    assert rows(res) == {"ph0": "", "ph1": ""}
    assert all(r["chunk_hits"] and r["text"] for r in res["main"])


def test_the_time_limit_in_the_crossings_keeps_the_matches_already_verified(tmp_path_factory, switch_on,
                                                                            monkeypatch):
    monkeypatch.setattr(cp, "_PROGRESS_TICK_SECONDS", 0)
    docs = _phrase_pages(1)
    for n in range(3):
        docs.append(fx.aggregate(f"sys:9970000{n}", "system",
                                 [(f"t{n}a", "פתח ברוך אתה"), (f"t{n}b", "מלך סוף")], sid=f"9970000{n}"))
    eng = _engine(tmp_path_factory, "stop_crossings", docs)
    placed = []
    real_map = eng._map_span_to_pages

    def mapping(*a, **k):
        placed.append(1)
        return real_map(*a, **k)
    monkeypatch.setattr(eng, "_map_span_to_pages", mapping)

    def progress(*_args):
        # The website's time limit (shared/research_worker.py::_time_limited): an
        # InterruptedError from the progress callback, here once a crossing is verified.
        if placed:
            raise InterruptedError("Search time limit reached")
    res = search(eng, TEXT, "literal", max_freq=4, progress_callback=progress)
    assert res["partial"] and res["cancelled"]
    assert rows(res) == {"ph0": "", "sys:99700000": ""}
    crossing = [r for r in res["main"] if r["uid"] == "sys:99700000"][0]
    assert crossing["match_page_uid"] == "t0a" and crossing["chunk_hits"]
