# -*- coding: utf-8 -*-
"""A query term holding a backslash (shared/search_engine.py::_escape_phrase_backslashes).

Every term is put inside "..." for Tantivy's query parser, where a backslash escapes the
next character: a term ending in one escaped the closing quote and the query was a syntax
error -- swallowed as "0 results" in Exact, an exception out of execute_search in Variants.
Doubled, the backslash is the literal character the term holds. Run on a small index built
by the real Indexer (tests/responsa_index_fixture.py).
"""
import os
from unittest.mock import patch

import pytest

from shared.config import Config
from shared.search_engine import SearchEngine, _escape_phrase_backslashes
from tests.responsa_index_fixture import build, engine as make_engine


def _sid(n):
    return f"99000000{n:03d}0205171"


V08 = [(_sid(1), 4101, 1, "אמר שלום\\ לכם"), (_sid(2), 4102, 1, "ספר שלום תורה")]


@pytest.fixture(scope="module")
def searcher(tmp_path_factory):
    root = build(tmp_path_factory.mktemp("query_backslash"), V08)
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


def test_every_backslash_is_doubled():
    assert _escape_phrase_backslashes('("שלום\\"^5) AND ("a\\\\b")') == '("שלום\\\\"^5) AND ("a\\\\\\\\b")'


@pytest.mark.parametrize("mode", ["literal", "variants", "variants_extended", "fuzzy"])
@pytest.mark.parametrize("query", ["שלום\\", "\\שלום", "של\\ום", "שלום\\\\", "שלום \\"])
def test_a_backslash_in_a_term_parses(searcher, mode, query):
    if mode != "fuzzy":
        searcher.index.parse_query(searcher.build_tantivy_query(query.split(), mode), ["content"])
    searcher.execute_search(query, mode, 0)   # raised in Variants before


@pytest.mark.parametrize("mode", ["literal", "variants"])
def test_a_trailing_backslash_finds_the_text_that_holds_it(searcher, mode):
    rows = searcher.execute_search("שלום\\", mode, 0) or []
    assert [r["uid"].split("_")[0] for r in rows] == ["IE4101"]
    # The plain word still finds both pages.
    assert len(searcher.execute_search("שלום", mode, 0) or []) == 2


def test_words_occur_takes_a_backslash(searcher):
    # The phrase's tokens are the word's (the tokenizer splits at a backslash); before,
    # the syntax error was swallowed as False.
    assert searcher.words_occur("שלום\\") is True
    assert searcher.words_occur("שלום") is True
