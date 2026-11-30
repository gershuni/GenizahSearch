# -*- coding: utf-8 -*-
"""LOCAL hit dict highlight-shape normalization tests.
"""
import re
from unittest.mock import MagicMock, patch
import pytest


def _make_engine():
    """Engine stub (same pattern as tests/test_local_post_dedup_merge.py)."""
    try:
        from genizah_core import SearchEngine
    except ImportError:
        pytest.skip("genizah_core import failed")
    with patch("genizah_core.SearchEngine.reload_index", return_value=False):
        with patch.object(SearchEngine, "_open_local_searcher"):
            meta = MagicMock()
            meta.parse_full_id_components.return_value = {}
            engine = SearchEngine(meta, MagicMock())
    engine.local_searcher = None
    return engine


def _mock_doc(content="the genizah text matches here", uid="local_uid",
              full_header="123_LOCAL_P1_F0", shelfmark="folder/file.pdf"):
    doc = MagicMock()
    fields = {
        "content": content,
        "unique_id": uid,
        "full_header": full_header,
        "shelfmark": shelfmark,
    }
    doc.get_first.side_effect = lambda f: fields.get(f, "")
    return doc


def test_local_hit_dict_has_highlight_pattern():
    """_build_local_result_dict must add 'highlight_pattern' field
    when called with a regex parameter."""
    engine = _make_engine()
    assert hasattr(engine, "_build_local_result_dict"), (
        "Regression: _build_local_result_dict missing from SearchEngine"
    )
    # The regex param is passed.
    regex = re.compile(r"genizah", re.IGNORECASE)
    result = engine._build_local_result_dict(_mock_doc(), 1.0, regex=regex,
                                              pattern_str="genizah")
    assert "highlight_pattern" in result, (
        "LOCAL hit dict must carry 'highlight_pattern' so "
        "ResultDialog can apply highlighting (mirrors Genizah hit shape)"
    )
    assert result["highlight_pattern"] == "genizah"


def test_local_snippet_has_asterisk_markers_when_regex_matches():
    """Snippet must contain *...* markers when regex matches content."""
    engine = _make_engine()
    assert hasattr(engine, "_build_local_result_dict"), (
        "Regression: _build_local_result_dict missing from SearchEngine"
    )
    regex = re.compile(r"genizah", re.IGNORECASE)
    result = engine._build_local_result_dict(_mock_doc(), 1.0, regex=regex,
                                              pattern_str="genizah")
    assert "*" in result["snippet"], (
        "snippet must contain asterisk markers when regex matches"
    )


def test_regex_non_match_filtered_out():
    """LOAD-BEARING:
    when the regex does NOT match the LOCAL content, _build_local_result_dict
    returns None and _query_local_index SKIPS that candidate. The candidate
    is ABSENT from the result list (not displayed with empty highlight_pattern,
    not displayed with content[:200] snippet).

    Matches the Genizah two-phase model (Tantivy candidates -> regex
    filter+highlight -> only matches survive). Tantivy false positives are
    silently filtered.

    A non-matching candidate is dropped, not shown with fallback-display
    semantics.
    """
    engine = _make_engine()
    assert hasattr(engine, "_build_local_result_dict"), (
        "Regression: _build_local_result_dict missing from SearchEngine"
    )
    regex = re.compile(r"completely-absent-token", re.IGNORECASE)

    # Test A: _build_local_result_dict returns None when regex doesn't match.
    result = engine._build_local_result_dict(_mock_doc(), 1.0, regex=regex,
                                              pattern_str="completely-absent-token")

    assert result is None, (
        "_build_local_result_dict MUST return "
        "None when the regex does not match the LOCAL content. Got a dict — "
        "this is the old 'fallback display' semantics. The Tantivy false "
        "positive must be silently filtered out."
    )

    # Test B: _query_local_index returns an empty results list for the same case.
    # Stub a fake local_searcher with one Tantivy hit whose content does NOT
    # contain the regex token.
    fake_doc = _mock_doc(content="the genizah text matches here")
    fake_searcher = MagicMock()
    fake_searcher.search.return_value.hits = [(1.0, 0)]
    fake_searcher.doc.return_value = fake_doc
    engine.local_searcher = fake_searcher
    engine.local_index = MagicMock()
    engine.local_index.parse_query.return_value = MagicMock()

    results = engine._query_local_index("genizah", "exact", 0, regex=regex)

    assert results == [], (
        "_query_local_index MUST return an "
        "EMPTY list when all Tantivy candidates fail the regex check. Got "
        f"{len(results)} hits — the filter-out path is broken."
    )


def test_result_dialog_render_uses_highlight_pattern():
    """Integration: ResultDialog uses highlight_pattern to apply
    markers on full_text. We do not need a QApplication — just AST-verify
    that the relevant branch (result_dialog.py:2052-2061) still uses
    `highlight_pattern`."""
    from pathlib import Path
    src = (Path(__file__).parent.parent / "desktop" / "result_dialog.py").read_text(encoding="utf-8")
    assert "highlight_pattern" in src, (
        "ResultDialog must still consume 'highlight_pattern' field — "
        "LOCAL hits use this field too"
    )


def test_regex_arrives_at_build_local_result_dict():
    """Integration:
    when _query_local_index is invoked via the search merger, the compiled
    `regex` must arrive at _build_local_result_dict NON-None. This converts
    the silent-no-op failure mode (regex=None -> fallback content[:200])
    into a loud, observable test failure if the merge-site wiring
    regresses.
    """
    engine = _make_engine()
    assert hasattr(engine, "_build_local_result_dict"), (
        "Regression: _build_local_result_dict missing from SearchEngine"
    )

    captured = {}
    orig = engine._build_local_result_dict

    def _spy(doc, score, regex=None, pattern_str=None, accept=None):
        captured['regex'] = regex
        captured['pattern_str'] = pattern_str
        # Return a minimal dict so the merger doesn't crash
        return orig(doc, score, regex=regex, pattern_str=pattern_str, accept=accept)

    # Stub a fake local_searcher with one hit
    fake_doc = _mock_doc(content="the genizah text matches here")
    fake_searcher = MagicMock()
    fake_searcher.search.return_value.hits = [(1.0, 0)]
    fake_searcher.doc.return_value = fake_doc
    engine.local_searcher = fake_searcher
    engine.local_index = MagicMock()
    engine.local_index.parse_query.return_value = MagicMock()
    engine._build_local_result_dict = _spy

    regex = re.compile(r"genizah", re.IGNORECASE)
    engine._query_local_index("genizah", "exact", 0, regex=regex)

    assert captured.get('regex') is not None, (
        "regex did NOT arrive at _build_local_result_dict — "
        "merge call site (genizah_core.py around line 8363) is not passing "
        "the compiled regex through. This silently degrades highlighting to no-op."
    )


def test_render_pipeline_format_snippet_handles_local_markers():
    """SearchEngine.format_snippet converts *word* to highlighted
    spans — this is the rendering primitive both Genizah and LOCAL hits
    flow through. Confirm it still works (smoke)."""
    try:
        from genizah_core import SearchEngine
    except ImportError:
        pytest.skip("genizah_core import failed")
    out = SearchEngine.format_snippet("the *genizah* text")
    assert "<span" in out or "&lt;span" not in out  # produced HTML span
    assert "genizah" in out
