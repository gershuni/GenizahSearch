# -*- coding: utf-8 -*-
"""The desktop Joins Lab's workbook: a result's row, the real workbook the rows build, and the file's name.

What is exported and when: tests/test_desktop_joins_pane.py.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

import desktop.join_workbench as jw


# --------------------------------------------------------------------------- #
# build_candidate_export_rows — Candidate -> shared-dossier result dict
# --------------------------------------------------------------------------- #


def _cand(**kw):
    base = dict(sys_id="990001", page=3, shelfmark="T-S 12.100",
                title="כותרת", snippet="...*מילה*...", full_text="full text",
                uid="990001|3")
    base.update(kw)
    return SimpleNamespace(**base)


def test_build_candidate_export_rows_shape():
    rows = jw.build_candidate_export_rows([_cand()])
    assert len(rows) == 1
    r = rows[0]
    assert r["sys_id"] == "990001"
    assert r["raw_file_hl"] == "...*מילה*..."
    assert r["full_text"] == "full text"
    assert r["uid"] == "990001|3"
    d = r["display"]
    assert d["id"] == "990001"
    assert d["shelfmark"] == "T-S 12.100"
    assert d["title"] == "כותרת"
    assert d["source"] == "Genizah"
    assert d["img"] == 3


def test_build_candidate_export_rows_defaults_and_none_page():
    # Missing shelfmark falls back to sys_id; page None -> empty img cell.
    rows = jw.build_candidate_export_rows([_cand(shelfmark="", page=None, title=None)])
    d = rows[0]["display"]
    assert d["shelfmark"] == "990001"   # sys_id fallback
    assert d["title"] == ""
    assert d["img"] == ""


def test_build_candidate_export_rows_empty():
    assert jw.build_candidate_export_rows([]) == []


# --------------------------------------------------------------------------- #
# Integration — assembled rows build a real 4-sheet workbook
# --------------------------------------------------------------------------- #


def test_candidate_rows_build_real_xlsx():
    """The assembled rows flow through the shared dossier builder and yield a
    valid 4-sheet workbook (catches sanitize_fn / header-shape regressions)."""
    try:
        from io import BytesIO

        import openpyxl

        from genizah_app import _build_search_results_xlsx_bytes
        from shared.export_dossier import main_header_row
    except Exception as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"export deps unavailable: {exc!r}")

    try:
        from shared_export_utils import sanitize_text_for_excel as _sanitize
    except Exception:  # pragma: no cover
        _sanitize = None

    rows = jw.build_candidate_export_rows([
        _cand(sys_id="990001", page=1, shelfmark="T-S 12.100"),
        _cand(sys_id="990002", page=2, shelfmark="T-S 12.101"),
    ])

    def _meta_resolver(sid):
        return {"shelfmark": f"shelf-{sid}", "title": f"title-{sid}",
                "library_code": "CUL", "library_name": "Cambridge"}

    content = _build_search_results_xlsx_bytes(
        results=rows,
        headers_main=main_header_row("en"),
        meta_resolver=_meta_resolver,
        sanitize_fn=_sanitize,
        lang="en",
        search_query="anchor query",
        search_mode="Joins Lab — Responsa-style (✓1 ?0 ✗0)",
    )
    assert isinstance(content, (bytes, bytearray)) and len(content) > 0

    wb = openpyxl.load_workbook(BytesIO(content))
    # Same 4-sheet structure as the main-search export.
    assert "Search Results" in wb.sheetnames
    assert "Manuscripts" in wb.sheetnames
    assert "Bibliography" in wb.sheetnames
    assert "Credits and Info" in wb.sheetnames


# --------------------------------------------------------------------------- #
# The file's name
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("shelf,expected", [
    ("T-S NS 324.11", "T-S_NS_324.11"),   # the user's example
    ("T-S 12.100", "T-S_12.100"),
    ("a/b:c", "a_b_c"),                    # slash + colon -> underscore
    ("  x  y  ", "x_y"),                   # collapse + trim
    ("", ""),
    (None, ""),
])
def test_normalize_shelfmark_for_filename(shelf, expected):
    assert jw.normalize_shelfmark_for_filename(shelf) == expected
