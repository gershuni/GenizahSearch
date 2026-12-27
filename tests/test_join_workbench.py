# -*- coding: utf-8 -*-
"""Tier-1 unit tests for desktop/join_workbench.py pure helpers.

These tests are import-safe without a QApplication and run headlessly in CI.
Pattern source: tests/test_joins_lab.py (same domain, pure-function + class-per-domain structure).
"""

from desktop.join_workbench import (
    badge_for_source,
    dedup_join_rows,
    r_sid,
    r_shelf,
    normalize_join_source,
    build_known_join_rows,
    puzzle_add_targets,
)


# ── Module-level helpers ──────────────────────────────────────────────────────


def _make_result(sys_id: str, page: int = 1, **extra) -> dict:
    """Build a realistic result dict matching the verified engine result-dict shape."""
    d = {
        "display": {
            "id": extra.pop("id", sys_id),
            "shelfmark": extra.pop("shelfmark", f"T-S 12.{sys_id[-3:]}"),
            "title": extra.pop("title", ""),
            "library_code": extra.pop("library_code", "CUL"),
            "img": page,
        },
        "uid": extra.pop("uid", f"{sys_id}_FGP_P{page:03d}"),
        "full_text": extra.pop("full_text", ""),
        "sys_id": sys_id,
    }
    d.update(extra)
    return d


# ── TestBadgeForSource ───────────────────────────────────────────────────────


class TestBadgeForSource:
    """Unit tests for badge_for_source() — source-provenance badge.

    Labels for 'user' and 'community' are resolved via tr() at CALL TIME
    (must-fix #9) — the test asserts the call-time result, not a frozen value.
    """

    def test_source_badge_mapping(self):
        """Covers all four known sources and the fallback."""
        # PGP light mode
        label, color = badge_for_source("PGP", is_dark=False)
        assert label == "PGP"
        assert color == "#0ea5e9"

        # FJMS dark mode
        label, color = badge_for_source("FJMS", is_dark=True)
        assert label == "FJMS"
        assert color == "#a78bfa"

        # user light mode
        label, color = badge_for_source("user", is_dark=False)
        assert color == "#10b981"

        # community light mode
        label, color = badge_for_source("community", is_dark=False)
        assert color == "#10b981"

        # unknown source → generic fallback
        label, color = badge_for_source("mystery", is_dark=False)
        assert "join" in label.lower() or "צירוף" in label
        assert color == "#6b7280"

    def test_pgp_light(self):
        label, color = badge_for_source("PGP", is_dark=False)
        assert label == "PGP"
        assert color == "#0ea5e9"

    def test_pgp_dark(self):
        label, color = badge_for_source("PGP", is_dark=True)
        assert label == "PGP"
        assert color == "#38bdf8"

    def test_fjms_light(self):
        label, color = badge_for_source("FJMS", is_dark=False)
        assert label == "FJMS"
        assert color == "#8b5cf6"

    def test_fjms_dark(self):
        label, color = badge_for_source("FJMS", is_dark=True)
        assert label == "FJMS"
        assert color == "#a78bfa"

    def test_user_light(self):
        _label, color = badge_for_source("user", is_dark=False)
        assert color == "#10b981"

    def test_user_dark(self):
        _label, color = badge_for_source("user", is_dark=True)
        assert color == "#34d399"

    def test_community_light(self):
        _label, color = badge_for_source("community", is_dark=False)
        assert color == "#10b981"

    def test_community_dark(self):
        _label, color = badge_for_source("community", is_dark=True)
        assert color == "#34d399"

    def test_unknown_source_gets_fallback_color(self):
        _label, color = badge_for_source("mystery", is_dark=False)
        assert color == "#6b7280"

    def test_unknown_source_dark_fallback(self):
        _label, color = badge_for_source("mystery", is_dark=True)
        assert color == "#9ca3af"

    def test_unknown_source_label_generic(self):
        label, _color = badge_for_source("mystery", is_dark=False)
        assert "join" in label.lower() or "צירוף" in label

    def test_none_source_gets_fallback(self):
        """None source key should gracefully fall back to the generic badge."""
        label, color = badge_for_source(None, is_dark=False)
        assert color == "#6b7280"
        assert "join" in label.lower() or "צירוף" in label

    def test_empty_source_gets_fallback(self):
        """Empty-string source key should gracefully fall back to the generic badge."""
        label, color = badge_for_source("", is_dark=False)
        assert color == "#6b7280"


# ── TestDedupJoinRows ────────────────────────────────────────────────────────


class TestDedupJoinRows:
    """Unit tests for dedup_join_rows() — order-insensitive (a,b) pair dedup."""

    def test_dedup_pairs(self):
        """Identical pair supplied in reverse order → deduped to 1 entry."""
        j1 = {"fragment_a": "T-S 12.1", "fragment_b": "T-S 12.2", "source": "PGP"}
        j2 = {"fragment_a": "T-S 12.2", "fragment_b": "T-S 12.1", "source": "FJMS"}
        result = dedup_join_rows([[j1], [j2]])
        assert len(result) == 1

    def test_identical_pair_reversed_first_source_wins(self):
        """When a pair appears in both lists, the first-list entry is kept (PGP priority)."""
        j1 = {"fragment_a": "T-S 12.1", "fragment_b": "T-S 12.2", "source": "PGP"}
        j2 = {"fragment_a": "T-S 12.2", "fragment_b": "T-S 12.1", "source": "FJMS"}
        result = dedup_join_rows([[j1], [j2]])
        assert result[0]["source"] == "PGP"

    def test_distinct_pairs_kept(self):
        """Two distinct pairs → both kept."""
        j1 = {"fragment_a": "T-S 12.1", "fragment_b": "T-S 12.2", "source": "PGP"}
        j2 = {"fragment_a": "T-S 12.1", "fragment_b": "T-S 12.3", "source": "FJMS"}
        result = dedup_join_rows([[j1], [j2]])
        assert len(result) == 2

    def test_empty_lists(self):
        """Empty input → empty result."""
        assert dedup_join_rows([]) == []
        assert dedup_join_rows([[]]) == []
        assert dedup_join_rows([[], []]) == []

    def test_single_list_single_item(self):
        j = {"fragment_a": "T-S 12.1", "fragment_b": "T-S 12.2", "source": "PGP"}
        result = dedup_join_rows([[j]])
        assert len(result) == 1
        assert result[0] is j

    def test_case_insensitive_dedup(self):
        """Pair keys are uppercased before comparison."""
        j1 = {"fragment_a": "t-s 12.1", "fragment_b": "T-S 12.2", "source": "PGP"}
        j2 = {"fragment_a": "T-S 12.1", "fragment_b": "t-s 12.2", "source": "FJMS"}
        result = dedup_join_rows([[j1], [j2]])
        assert len(result) == 1

    def test_three_sources_dedup(self):
        """Same pair from three sources → 1 result (first source wins)."""
        j1 = {"fragment_a": "A", "fragment_b": "B", "source": "PGP"}
        j2 = {"fragment_a": "B", "fragment_b": "A", "source": "FJMS"}
        j3 = {"fragment_a": "A", "fragment_b": "B", "source": "user"}
        result = dedup_join_rows([[j1], [j2], [j3]])
        assert len(result) == 1
        assert result[0]["source"] == "PGP"


# ── TestResultAccessors ──────────────────────────────────────────────────────


class TestResultAccessors:
    """Unit tests for r_sid/r_shelf/r_title/r_text/r_lib accessors."""

    def test_r_sid_display_id(self):
        res = _make_result("990001")
        assert r_sid(res) == "990001"

    def test_r_sid_sys_id_fallback(self):
        res = {"sys_id": "990002"}
        assert r_sid(res) == "990002"

    def test_r_sid_empty(self):
        assert r_sid({}) == ""

    def test_r_shelf_display_shelfmark(self):
        res = _make_result("990001", shelfmark="T-S 12.1")
        assert r_shelf(res) == "T-S 12.1"

    def test_r_shelf_top_level_fallback(self):
        res = {"shelfmark": "T-S 12.2"}
        assert r_shelf(res) == "T-S 12.2"

    def test_r_shelf_uid_fallback(self):
        res = {"uid": "990001_FGP_P001"}
        assert r_shelf(res) == "990001_FGP_P001"

    def test_r_shelf_question_mark_last_resort(self):
        assert r_shelf({}) == "?"



# ── TestNormalizeJoinSource ──────────────────────────────────────────────────


class TestNormalizeJoinSource:
    """Unit tests for normalize_join_source() — source string normalization."""

    def test_explicit_source_string(self):
        assert normalize_join_source({"source": "user"}) == "user"
        assert normalize_join_source({"source": "PGP"}) == "PGP"
        assert normalize_join_source({"source": "FJMS"}) == "FJMS"
        assert normalize_join_source({"source": "community"}) == "community"

    def test_is_local_true_no_source(self):
        """is_local=True with no source → 'user'."""
        assert normalize_join_source({"is_local": True}) == "user"

    def test_no_source_no_local(self):
        """No source, no is_local → empty string."""
        assert normalize_join_source({}) == ""

    def test_empty_source_with_is_local(self):
        """Empty source with is_local=True → 'user'."""
        assert normalize_join_source({"source": "", "is_local": True}) == "user"


# ── TestBuildKnownJoinRows ───────────────────────────────────────────────────


class TestBuildKnownJoinRows:
    """Unit tests for build_known_join_rows() — four-source merge + per-member rows."""

    def test_empty_all_sources_returns_empty(self):
        """No joins from any source → empty list."""
        assert build_known_join_rows([], [], [], [], "990001", "T-S 1") == []

    def test_single_user_join_single_member(self):
        """A single A-B join → one member row (B)."""
        user_joins = [
            {"fragment_a": "T-S 1", "fragment_b": "T-S 2",
             "source": "user", "document_id_a": "990001", "document_id_b": "X"}
        ]
        rows = build_known_join_rows(user_joins, [], [], [], "990001", "T-S 1")
        assert len(rows) == 1
        assert rows[0]["other_shelf"] == "T-S 2"
        assert rows[0]["source"] == "user"

    def test_transitive_abc_surfaces_both_members(self):
        """A-B + B-C transitive chain → both B and C surface as members.

        must-fix #5: the connected group includes all members, not just direct joins.
        """
        user_joins = [
            {"fragment_a": "T-S 1", "fragment_b": "T-S 2",
             "source": "user", "document_id_a": "990001", "document_id_b": "X"},
            {"fragment_a": "T-S 2", "fragment_b": "T-S 3",
             "source": "user", "document_id_a": "X", "document_id_b": "Y"},
        ]
        rows = build_known_join_rows(user_joins, [], [], [], "990001", "T-S 1")
        shelves = {r["other_shelf"] for r in rows}
        assert "T-S 2" in shelves
        assert "T-S 3" in shelves

    def test_community_only_pair_survives_with_community_source(self):
        """Community-only join survives with source='community' (green badge)."""
        community_joins = [
            {"fragment_a": "T-S 1", "fragment_b": "T-S 9",
             "source": "community", "document_id_a": "990001", "document_id_b": ""}
        ]
        rows = build_known_join_rows([], [], [], community_joins, "990001", "T-S 1")
        assert len(rows) == 1
        assert rows[0]["source"] == "community"
        assert rows[0]["other_shelf"] == "T-S 9"

    def test_four_source_merge_and_dedup(self):
        """Joins from all four sources → merged and deduped, one row per member."""
        user_joins = [
            {"fragment_a": "T-S 1", "fragment_b": "T-S 2",
             "source": "user", "document_id_a": "990001", "document_id_b": "X"},
            {"fragment_a": "T-S 2", "fragment_b": "T-S 3",
             "source": "user", "document_id_a": "X", "document_id_b": "Y"},
        ]
        community_joins = [
            {"fragment_a": "T-S 1", "fragment_b": "T-S 9",
             "source": "community", "document_id_a": "990001", "document_id_b": ""}
        ]
        rows = build_known_join_rows(user_joins, [], [], community_joins, "990001", "T-S 1")
        shelves = {r["other_shelf"] for r in rows}
        srcs = {r["other_shelf"]: r["source"] for r in rows}
        assert "T-S 2" in shelves
        assert "T-S 3" in shelves
        assert "T-S 9" in shelves
        assert srcs["T-S 9"] == "community"


class TestPuzzleAddTargets:
    """puzzle_add_targets() — anchor auto-add + dedup."""

    def test_anchor_always_first_and_present(self):
        assert puzzle_add_targets("ANCH", ["M1", "M2"]) == ["ANCH", "M1", "M2"]

    def test_anchor_not_duplicated_when_among_members(self):
        # "if the anchor already there it does not add it again"
        assert puzzle_add_targets("ANCH", ["M1", "ANCH", "M2"]) == ["ANCH", "M1", "M2"]

    def test_members_deduped(self):
        assert puzzle_add_targets("ANCH", ["M1", "M1", "M2"]) == ["ANCH", "M1", "M2"]

    def test_empty_and_falsy_sids_dropped(self):
        assert puzzle_add_targets("ANCH", ["", None, "  ", "M1"]) == ["ANCH", "M1"]

    def test_empty_members_returns_anchor_only(self):
        assert puzzle_add_targets("ANCH", []) == ["ANCH"]

    def test_no_anchor_no_members_returns_empty(self):
        assert puzzle_add_targets("", []) == []

    def test_whitespace_trimmed_for_dedup(self):
        assert puzzle_add_targets("ANCH", [" ANCH ", "M1"]) == ["ANCH", "M1"]
