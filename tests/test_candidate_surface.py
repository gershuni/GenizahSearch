# -*- coding: utf-8 -*-
"""The Joins Lab's results as a table: its columns, what sorts, and that several rows can be chosen."""
from __future__ import annotations

from shared.joins_lab import Candidate
from web.components.candidate_grid import _make_table_rows, get_table_columns, get_table_config


def _names(text_results: bool) -> list:
    return [c["name"] for c in get_table_columns(text_results)]


def test_a_searchs_table_has_the_text_the_page_and_the_score():
    assert _names(True) == ["shelfmark", "holds", "snippet", "material", "dimensions", "page", "score", "triage"]


def test_look_alikes_have_none_of_the_three():
    """They come from the images: no matched text, no page, no score; the columns would stand empty."""
    assert _names(False) == ["shelfmark", "holds", "material", "dimensions", "triage"]


def test_every_column_but_the_mark_sorts():
    assert [c["name"] for c in get_table_columns() if not c["sortable"]] == ["triage"]


def test_several_rows_can_be_chosen():
    assert get_table_config()["selection"] == "multiple"


def test_a_row_has_every_columns_value_and_a_plain_shelfmark():
    cand = Candidate(sys_id="990000010205171", shelfmark="T-S 1.1", title="Haggadah", library_code="CUL",
                     page=3, score=1.5, snippet="one *two*", via_vs=True)
    row, = _make_table_rows([cand], {cand.sys_id: "yes"}, {cand.sys_id: {
        "material": "Paper", "width_cm": 12.0, "height_cm": 17.5, "domain": "Piyyut"}})
    assert all(column["field"] in row for column in get_table_columns())
    assert row["shelfmark"] == row["shelfmark_raw"] == "T-S 1.1"       # no badge written before it
    assert row["dimensions"] == "12.0×17.5 cm" and row["page"] == 3
    assert "Haggadah" in row["holds"] and "Piyyut" in row["holds"]


def test_the_pages_of_the_missing_words_have_a_text_too():
    """The engine gives them no snippet, only their lines at the tear; the table took them for look-alikes."""
    cand = Candidate(sys_id="990000010205171", shelfmark="T-S 1.1", title="", library_code="CUL", page=3, score=1.5,
                     snippet="")
    fits = {cand.key: {"places": 2, "of": 2, "lines": [["aa bb", [[0, 2]]], None, ["cc", []], ["dd", [[0, 2]]]]}}
    row, = _make_table_rows([cand], {}, {}, fits=fits)
    assert row["snippet"] == "aa bb … dd" and row["page"] == 3
    assert _make_table_rows([cand], {}, {})[0]["snippet"] == ""
