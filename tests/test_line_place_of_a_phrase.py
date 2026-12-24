"""A phrase at the start or the end of a line (Text Position "Line starts" / "Line ends").

The position's own field holds a line's first (last) word alone, so a phrase looked up in it was
found only on pages where each of its words opened (closed) some line: on the real index, Exact,
`ברוך אתה` at a line's start gave 787 pages of 3,606 (2026-12-24). The words are looked up as in
any search now, and every match is held to its place.
"""
import pytest

tantivy = pytest.importorskip("tantivy")

from tests.responsa_fixture import build_main, make_engine, release  # noqa: E402

A, B, C = "ברוך", "אתה", "אמן"
MANUSCRIPTS = {
    "990301": [("starts", f"פתח דבר\n{A} {B} יוצר")],                   # opens a line; its second word opens none
    "990302": [("ends", f"וכן {A} {B}\nסוף דבר")],                      # closes one; its first word closes none
    "990303": [("middle", f"וכן {A} {B} יוצר\nסוף דבר")],               # neither
    "990304": [("later", f"וכן {A} {B} יוצר\n{A} {B} עוד")],            # the second time only
    "990305": [("apart", f"{A} הוא\n{B} הוא")],                         # each word opens a line; no phrase
    "990306": [("bracket", f"סוף\n[{A} {B}] יוצר")],                    # the bracket is part of the word
    "990307": [("over1", f"סוף דבר\n{A}"), ("over2", f"{B} יוצר")],     # over a page break, from a line's start
    "990308": [("mid1", f"סוף דבר {A}"), ("mid2", f"{B}\nיוצר")],       # over one, to a line's end
    "990309": [("three", f"דבר\n{A} {B} {C}\nסוף")],
    # Two matches over one break with a word allowed between: the first starts mid-line, the second a line.
    "990310": [("twice1", f"וכן {A}\n{A}"), ("twice2", f"{B} הוא")],
}


@pytest.fixture(scope="module")
def eng(tmp_path_factory):
    root = tmp_path_factory.mktemp("lineplace")
    build_main(root, MANUSCRIPTS)
    engine = make_engine(root)
    yield engine
    release(engine)


def _found(eng, query, place, mode="literal", gap=0, **kw):
    rows = eng.execute_search(query, mode, gap, text_position=place, corpus_scope="genizah", **kw)
    return {r["uid"] for r in rows}


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_a_phrase_opens_a_line(eng, mode):
    assert _found(eng, f"{A} {B}", "line_start", mode) == {"starts", "later", "bracket", "over1", "three", "twice1"}


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_a_phrase_closes_a_line(eng, mode):
    assert _found(eng, f"{A} {B}", "line_end", mode) == {"ends", "mid1"}


def test_three_words_and_words_between_them(eng):
    assert _found(eng, f"{A} {B} {C}", "line_start") == {"three"} == _found(eng, f"{A} {B} {C}", "line_end")
    assert _found(eng, f"{A} {C}", "line_end", gap=1) == {"three"}


def test_a_match_over_a_page_break_is_held_to_its_place_too(eng):
    """The whole manuscript gives only these; one that starts mid-line is no line's start."""
    rows = {r["uid"]: r for r in eng.execute_search(f"{A} {B}", "literal", 0, corpus_scope="genizah")}
    assert {"over1", "mid1"} <= set(rows)
    assert "mid1" not in _found(eng, f"{A} {B}", "line_start")
    assert "over1" not in _found(eng, f"{A} {B}", "line_end")


@pytest.mark.parametrize("mode", ["literal", "variants"])
def test_a_match_out_of_place_over_a_break_does_not_hide_the_next(eng, mode):
    row, = (r for r in eng.execute_search(f"{A} {B}", mode, 1, text_position="line_start", corpus_scope="genizah")
            if r["uid"] == "twice1")
    assert f"וכן {A}\n*{A}\n{B}*" in row["raw_file_hl"]


def test_the_row_marks_the_phrase_that_stands_there(eng):
    row, = (r for r in eng.execute_search(f"{A} {B}", "literal", 0, text_position="line_start", corpus_scope="genizah")
            if r["uid"] == "later")
    assert f"*{A} {B}* עוד" in row["raw_file_hl"]


def test_within_manuscripts(eng, monkeypatch):
    monkeypatch.setattr(eng, "_load_browse_map", lambda: {
        sid: [{"uid": uid} for uid, _text in pages] for sid, pages in MANUSCRIPTS.items()})
    assert _found(eng, f"{A} {B}", "line_start", restrict_sys_ids={"990301", "990303"}) == {"starts"}


def test_the_other_places_are_as_they_were(eng):
    assert _found(eng, A, "line_start") >= {"starts", "later", "apart", "three"}
    assert "middle" not in _found(eng, A, "line_start")
    assert _found(eng, f"{A} הוא", "start") == {"apart"}
    assert _found(eng, f"L2:{A}", "line_start") == {"starts", "later", "over1", "three", "twice1"}     # the second line's word
