"""A search held to a page's first or last lines (execute_search's text_position 'first_lines' / 'last_lines',
the Joins Lab's simple search), alone or with a place in the line."""
import pytest

tantivy = pytest.importorskip("tantivy")

from shared.indexer import EDGE_LINES, in_edge_lines  # noqa: E402
from tests.responsa_fixture import build_main, make_engine, release  # noqa: E402

A, B, X = "ברוך", "אתה", "שורה"
LINES = [X] * 8


def _page(at, words=f"{A} {B} הוא"):
    lines = list(LINES)
    lines[at] = words
    return "\n".join(lines)


MANUSCRIPTS = {
    "990401": [("first", _page(0)), ("third", _page(2)), ("fourth", _page(3))],
    "990402": [("fifth", _page(4)), ("sixth", _page(5)), ("last", _page(7))],
    "990403": [("twice", _page(4) + "\n\n" + f"{X} {A} {B}")],                 # the second time only, after an empty line
    "990404": [("inside", _page(1, f"{X} {A} {B}")), ("bracket", _page(0, f"[{A}] {B}"))],
    "990405": [("over1", _page(7, A)), ("over2", f"{B}\n" + _page(3, X))],      # a match over the page's end is neither
    "990406": [("short1", "קטן"), ("short2", "דף")],          # two pages of one line: as one text, its first two lines
    "990407": [("alone", f"{X} גשם\nגשם טל"), ("later", f"גשם טל {X}\n{X} גשם טל\n{X}\n{X}\n[גשם] טל"),
               ("longer", f"גשם טל {X}\n{X} גשם טל"), ("one", f"גשם {X}\nגשם"), ("near", f"גשס טל\n{X}")],
}


@pytest.fixture(scope="module")
def eng(tmp_path_factory):
    root = tmp_path_factory.mktemp("edgelines")
    build_main(root, MANUSCRIPTS)
    engine = make_engine(root)
    yield engine
    release(engine)


def _found(eng, query, place, mode="literal", **kw):
    rows = eng.execute_search(query, mode, 0, text_position=place, corpus_scope="genizah", **kw)
    return {r["uid"] for r in rows}


FIRST, LAST = {"first", "third", "inside", "bracket"}, {"sixth", "last", "twice"}


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy", "Regex"])
def test_a_phrase_in_the_first_or_the_last_lines(eng, mode):
    assert EDGE_LINES == 3
    # Regex reads the text as written, its brackets too.
    assert _found(eng, f"{A} {B}", "first_lines", mode) == (FIRST - {"bracket"} if mode == "Regex" else FIRST)
    assert _found(eng, f"{A} {B}", "last_lines", mode) == LAST


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy", "Regex"])
def test_a_match_from_one_page_to_the_next_is_on_neither(eng, mode):
    query = r"קטן\s+דף" if mode == "Regex" else "קטן דף"
    assert _found(eng, query, None, mode)
    assert not _found(eng, query, "first_lines", mode) and not _found(eng, query, "last_lines", mode)


def test_one_word(eng):
    assert _found(eng, A, "first_lines") == FIRST and _found(eng, A, "last_lines") == LAST | {"over1"}


def test_with_a_place_in_the_line(eng):
    assert _found(eng, f"{A} {B}", "first_lines+line_start") == FIRST - {"inside"}
    assert _found(eng, f"{A} {B}", "last_lines+line_end") == {"twice"}


@pytest.mark.parametrize("mode, near", [("literal", set()), ("fuzzy", {"near"})])
def test_words_that_are_a_whole_line(eng, mode, near):
    """Neither a line that only starts with them nor one that only ends with them."""
    assert _found(eng, "גשם טל", "whole_line", mode) == {"alone", "later"} | near
    assert _found(eng, "גשם טל", "first_lines+whole_line", mode) == {"alone"} | near
    assert _found(eng, "גשם", "whole_line", mode) == {"one"}


@pytest.mark.parametrize("query, first, last", [
    (f"{A} {B}", FIRST, LAST), (f"#{A}", FIRST, LAST | {"over1"}), (f"|{A} {B}", FIRST - {"inside"}, LAST - {"twice"})])
def test_words_with_signs_and_lines_of_words(eng, query, first, last):
    options = {"responsa_mode": True, "one_page": True}
    assert _found(eng, query, "first_lines", "exact", responsa_options=options) == first
    assert _found(eng, query, "last_lines", "exact", responsa_options=options) == last


def test_the_match_that_stands_there_is_the_one_marked(eng):
    row, = (r for r in eng.execute_search(f"{A} {B}", "literal", 0, text_position="last_lines", corpus_scope="genizah")
            if r["uid"] == "twice")
    assert row["raw_file_hl"].rstrip().endswith(f"{X} *{A} {B}*")


def test_an_edition_is_read_so_too():
    import re

    from shared.editions_search import edition_position_ok
    text = _page(2)
    match = re.search(A, text)
    assert edition_position_ok(text, match, "first_lines") and not edition_position_ok(text, match, "last_lines")
    for line, whole in ((f"{A} {B}.", True), (f"{A} {B} {X}", False), (f"{X} {A} {B}", False)):
        assert edition_position_ok(line, re.search(f"{A} {B}", line), "whole_line") is whole


def test_the_other_places_are_not_these():
    assert not any(in_edge_lines(place) for place in (None, "", "start", "end", "line_start", "line_end"))
