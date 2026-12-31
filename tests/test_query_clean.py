# -*- coding: utf-8 -*-
"""Invisible characters pasted with a query (shared/query_clean.py).

A query copied from a word processor, a web page or a PDF often carries a direction
mark, an isolate or a zero-width space. The verifier's pattern was built from the term
as given, so such a query matched nothing and the search said "0 results"; a mark
before a mode sign (``=``, ``?``, ``%``) also hid the sign. Here the engine is run on a
small index built by the real Indexer (tests/responsa_index_fixture.py).
"""
import os
import re

import pytest

from shared.config import Config
from shared.query_clean import clean_query, clean_words, strip_format_chars, strip_leading_invisible
from shared.search_engine import SearchEngine
from shared.search_mode_signs import split_mode_sign
from tests.responsa_index_fixture import build, engine as make_engine

WORD = "שלום"
RLM, LRM, RLE, PDF, ZWSP, BOM, RLI, PDI = ("‏", "‎", "‫", "‬",
                                         "​", "﻿", "⁧", "⁩")

#: The query shapes an audit reproduced as "0 results", and two more of the same kind.
SHAPES = {
    "leading RLM": RLM + WORD,
    "trailing RLM": WORD + RLM,
    "embedding around": RLE + WORD + PDF,
    "trailing ZWSP": WORD + ZWSP,
    "leading LRM": LRM + WORD,
    "BOM": BOM + WORD,
    "isolate around": RLI + WORD + PDI,
    "soft hyphen inside": "של­ום",
}


# --- the pure function ---------------------------------------------------------------

@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_every_shape_cleans_to_the_plain_word(shape):
    assert strip_format_chars(SHAPES[shape]) == WORD


def test_the_search_box_drops_only_the_start():
    """clean_query reads a box before its mode is known: the start (so the sign is seen),
    whitespace at the end; the engine cleans the rest in every mode but Regex."""
    assert clean_query("  " + RLM + ZWSP + "=" + WORD + RLM + " ") == "=" + WORD + RLM
    assert clean_query(" x ") == "x"


ARABIC_ZWNJ = "می‌خواهم"   # می‌خواهم: a ZWNJ inside the spelling


def test_a_joiner_between_arabic_letters_is_kept():
    assert strip_format_chars(ARABIC_ZWNJ) == ARABIC_ZWNJ
    assert strip_format_chars("ل‍ا") == "ل‍ا"            # ZWJ too
    assert strip_format_chars(RLM + ARABIC_ZWNJ + RLM) == ARABIC_ZWNJ


def test_a_joiner_beside_a_hebrew_letter_or_at_an_edge_is_removed():
    assert strip_format_chars("של\u200cום") == WORD
    assert strip_format_chars("של\u200dום") == WORD
    assert strip_format_chars("\u200c" + WORD + "\u200d") == WORD
    assert strip_format_chars("\u200c\u0645\u06cc") == "\u0645\u06cc"           # an Arabic word's edge
    assert strip_format_chars("\u0645\u200c" + WORD) == "\u0645" + WORD             # Arabic | Hebrew


def test_a_zero_width_space_between_words_is_a_space():
    assert strip_format_chars(WORD + ZWSP + "עולם") == WORD + " עולם"
    assert strip_format_chars(WORD + " " + ZWSP + " עולם") == WORD + " עולם"   # collapsed
    assert strip_format_chars(ZWSP + WORD + ZWSP) == WORD                       # edges removed
    assert strip_format_chars(WORD + "\u2060עולם") == WORD + "עולם"            # the word joiner joins


def test_the_other_named_marks_are_removed_and_other_format_characters_kept():
    for mark in ("\u061c", "\u202a", "\u202d", "\u202e", "\u2066", "\u2068", "\u2060"):
        assert strip_format_chars(mark + WORD + mark) == WORD, hex(ord(mark))
    # Not in the named set: every other format character stays ("remove what is named").
    for other in ("\u2062", "\u180e", "\U000e0041", "\ufff9", "\ufffb"):
        assert strip_format_chars(WORD + other) == WORD + other, hex(ord(other))


def test_visible_text_is_left_as_it_is():
    # Nikud, geresh/gershayim, punctuation and Latin letters are not format characters.
    text = "שָׁלוֹם ר\"ת T-S 12.123 a'b ?=%"
    assert strip_format_chars(text) == text
    assert clean_query(" x ") == "x"


def test_a_query_of_marks_alone_is_empty():
    assert clean_query(RLM + ZWSP + " " + BOM) == ""
    assert clean_query(None) == ""
    assert strip_format_chars(None) is None


def test_not_words_are_cleaned_and_emptied_ones_dropped():
    assert clean_words([RLM + "לא", ZWSP, "כן"]) == ["לא", "כן"]
    assert clean_words(["לא" + ZWSP + "כן"]) == ["לא", "כן"]
    assert clean_words(None) is None


# --- the mode signs ------------------------------------------------------------------

@pytest.mark.parametrize("sign,mode", [("=", "exact"), ("?", "variants"), ("%", "Catalog"),
                                       ("$", "Title"), ("#", "Shelfmark")])
def test_a_leading_mark_does_not_hide_the_sign(sign, mode):
    eng = SearchEngine.__new__(SearchEngine)
    assert eng.parse_query_syntax(RLM + sign + WORD) == (mode, WORD)
    assert eng.parse_query_syntax(RLE + sign + WORD + PDF) == (mode, WORD)
    # The /search box's live switch and the go-to boxes read the same table.
    assert split_mode_sign(RLM + sign + " " + WORD, catalog_served=True) == (mode, WORD)


def test_without_a_sign_the_query_comes_back_as_given():
    """The engine cleans it where it knows the mode (never in Regex)."""
    eng = SearchEngine.__new__(SearchEngine)
    assert eng.parse_query_syntax(RLM + ZWSP) == (None, RLM + ZWSP)
    assert eng.parse_query_syntax(RLM + "#" + WORD, responsa_mode=True) == (None, RLM + "#" + WORD)
    assert clean_query(RLM + ZWSP) == ""          # and the boxes read marks alone as empty


#: A Regex pattern with a literal ZWNJ in a class, and the same written with an escape.
LITERAL_PATTERN = "של[\u200c]ום" + RLM
ESCAPED_PATTERN = "של[\\u200c]ום"


@pytest.mark.parametrize("pattern", [LITERAL_PATTERN, ESCAPED_PATTERN])
def test_a_regex_pattern_after_its_sign_is_untouched(pattern):
    eng = SearchEngine.__new__(SearchEngine)
    assert eng.parse_query_syntax(RLM + "/" + pattern) == ("Regex", pattern)
    assert split_mode_sign(RLM + "/ " + pattern, catalog_served=True) == ("Regex", pattern)
    assert strip_leading_invisible(RLM + ZWSP + "/" + pattern) == "/" + pattern


@pytest.mark.parametrize("pattern", [LITERAL_PATTERN, ESCAPED_PATTERN])
def test_a_regex_pattern_reaches_the_engine_unchanged(pattern):
    """execute_search cleans every mode's query but Regex's: the pattern goes on as given."""
    eng = SearchEngine.__new__(SearchEngine)
    seen = []

    def leg(query_str, mode, gap, **kw):
        seen.append(query_str)
        return []
    eng._execute_search_leg = leg
    eng.execute_search(pattern, "Regex", 0)
    eng.execute_search(pattern, "literal", 0)
    assert seen[0] == pattern
    assert seen[1] == strip_format_chars(pattern)


# --- the engine, on a real index -----------------------------------------------------

def _sid(n):
    return f"99000000{n:03d}0205171"


V08 = [(_sid(1), 4001, 1, "אמר שלום לכם"), (_sid(2), 4002, 1, "ספר תורה"), (_sid(3), 4003, 1, "דרש אלמקדס בישראל")]


@pytest.fixture(scope="module")
def searcher(tmp_path_factory):
    root = build(tmp_path_factory.mktemp("query_clean"), V08)
    from unittest.mock import patch
    browse = patch.object(Config, "BROWSE_MAP", os.path.join(root, "browse_map.pkl"))
    browse.start()
    SearchEngine._shared_browse_map = None
    eng = make_engine(root)
    try:
        yield eng
    finally:
        eng.close_index()
        SearchEngine._shared_browse_map = None
        browse.stop()


def _patterns(eng, query, mode):
    """The verifier patterns execute_search compiled for *query*, and its result uids."""
    seen = []
    original = eng.build_regex_pattern

    def spy(terms, *args, **kwargs):
        regex = original(terms, *args, **kwargs)
        seen.append(regex.pattern if regex is not None else None)
        return regex
    eng.build_regex_pattern = spy
    try:
        rows = eng.execute_search(query, mode, 0) or []
    finally:
        del eng.build_regex_pattern
    return seen, sorted(r["uid"] for r in rows)


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_a_pasted_mark_finds_what_the_plain_word_finds(searcher, mode, shape):
    plain_patterns, plain_rows = _patterns(searcher, WORD, mode)
    assert plain_rows, "the fixture's word must be found"
    patterns, rows = _patterns(searcher, SHAPES[shape], mode)
    assert rows == plain_rows
    assert patterns == plain_patterns
    assert all(p is None or not re.search("[​-‏‪-‮⁦-⁩﻿­]", p)
               for p in patterns)


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_alef_lamed_copied_as_one_sign_finds_the_two_letters(searcher, mode):
    plain_patterns, plain_rows = _patterns(searcher, "אלמקדס בישראל", mode)
    assert plain_rows
    assert _patterns(searcher, "\ufb4fמקדס בישר\ufb4f", mode) == (plain_patterns, plain_rows)
    leg = searcher.execute_search_leg("\ufb4fמקדס", mode, 0, "main")["rows"]
    assert [r["uid"] for r in leg] == plain_rows


def test_the_sign_stays_in_a_pattern_and_in_a_search_of_the_readers_own_files():
    eng = object.__new__(SearchEngine)
    seen = []
    eng._execute_search_leg = lambda query_str, mode, gap, **kw: seen.append(query_str) or []
    eng.execute_search("\ufb4fב", "Regex", 0)
    eng.execute_search("\ufb4fב", "literal", 0, corpus_scope="local")
    eng.execute_search("\ufb4fב", "literal", 0)
    assert seen == ["\ufb4fב", "\ufb4fב", "אלב"]


def test_a_composition_reads_the_sign_as_the_two_letters():
    from shared.composition_windows import composition_tokens
    assert composition_tokens("דרש \ufb4fמקדס") == (["דרש", "אלמקדס"], [(0, 3), (4, 9)])


def test_a_not_word_with_a_mark_still_excludes(searcher):
    _, rows = _patterns(searcher, WORD, "literal")
    assert rows
    assert searcher.execute_search(WORD, "literal", 0, exclude_words=[RLM + "לכם"]) == []


def test_a_query_of_marks_alone_finds_what_an_empty_query_finds(searcher):
    assert (searcher.execute_search(RLM + ZWSP, "literal", 0) or []) == (
        searcher.execute_search("", "literal", 0) or [])


# --- the composition / parallels input: its tokenizers already drop the marks ---------

@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_composition_tokenizers_already_drop_the_marks(shape):
    from shared.passage_normalize import norm_stream, norm_stream_fast
    text = "אמר " + SHAPES[shape] + " לכם"
    assert norm_stream_fast(text) == norm_stream_fast("אמר " + WORD + " לכם")
    assert norm_stream(text)[0] == norm_stream("אמר " + WORD + " לכם")[0]
    if shape != "soft hyphen inside":
        # The word method's tokens (search_composition_logic): the marks are separators,
        # so a mark beside a word leaves the word whole. (A mark INSIDE a word splits it.)
        assert re.findall(Config.WORD_TOKEN_PATTERN, text) == ["אמר", WORD, "לכם"]


@pytest.mark.parametrize("mode", ["literal", "variants", "fuzzy"])
def test_two_words_joined_by_a_zero_width_space_are_the_two_words(searcher, mode):
    joined_patterns, joined = _patterns(searcher, WORD + ZWSP + "לכם", mode)
    spaced_patterns, spaced = _patterns(searcher, WORD + " לכם", mode)
    assert spaced, "the fixture holds the phrase"
    assert (joined_patterns, joined) == (spaced_patterns, spaced)


@pytest.mark.parametrize("text", [
    "/" + ZWSP + "[\u200c]" + WORD,           # cleaning would make "/ " and then "[]"
    "/" + RLM + "[\u200c]" + WORD,
    RLM + "/" + ZWSP + "[\u200c]" + WORD,
])
def test_a_regex_sign_is_read_before_cleaning_never_after(text):
    """A string that ends up in Regex mode is the reader's pattern,
    character for character after the sign; if the start-cleaned input does not begin with
    the Regex sign, the query is not Regex at all."""
    eng = SearchEngine.__new__(SearchEngine)
    lead = strip_leading_invisible(text)
    pattern = lead[1:]
    assert eng.parse_query_syntax(text) == ("Regex", pattern)
    # The live switch needs "/ ": without the space it leaves the text for the engine.
    assert split_mode_sign(text, catalog_served=True) == (None, text)
    mode, rest = split_mode_sign(RLM + "/ " + pattern, catalog_served=True)
    assert (mode, rest) == ("Regex", pattern)


@pytest.mark.parametrize("pattern", ["\u200b?" + WORD, "\u200f=" + WORD, "\u200b/x", ZWSP + "[\u200c]" + WORD, "=" + WORD])
def test_a_box_already_in_regex_mode_is_neither_cleaned_nor_re_read(pattern):
    """A box in Regex mode is read as plain .strip() read it (outer
    whitespace only), and no sign is read in it (the apps pass parse_query_syntax its
    bypass, as for Responsa): the pattern goes to the engine as it is."""
    eng = SearchEngine.__new__(SearchEngine)
    assert clean_query("  " + pattern + " ", regex=True) == pattern
    assert eng.parse_query_syntax(pattern, responsa_mode=True) == (None, pattern)


@pytest.mark.parametrize("text", [RLM + "= " + WORD, ZWSP + "? x", RLE + "$ x" + PDF])
def test_in_a_regex_box_the_live_shortcut_reads_the_text_as_it_is(text):
    assert split_mode_sign(text, catalog_served=True, regex_box=True) == (None, text)
    assert split_mode_sign("= " + WORD, catalog_served=True, regex_box=True) == ("exact", WORD)
