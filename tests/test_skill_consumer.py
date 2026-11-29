"""RED tests for Phase 81B Claude Skill Consumer.

Covers SKILL-04 (honesty annotations), SKILL-05 (known-witness flag/exclude policy),
and SKILL-02 (merge-by-uid staged discovery).

These tests fail at collection time with ModuleNotFoundError until Plan 03 lands
format_output.py, normalize_shelfmark.py, and stage.py in the skill source tree.
That is the intended RED state — Plan 03's acceptance criteria flips them GREEN.

text_source mapping: the API has no 'full' value. 'pgp_transcription' and the
scholarly editions read with browse version= ('fgp_edition', 'pgp_edition') are
full text (no honesty annotation); 'snippet', 'none' and unknown values are not.
"""
import json

import pytest
from tests.conftest_skill import load_fixture
from skills.cairo_genizah_research.scripts.format_output import (
    apply_known_witness_policy, honesty_annotation, render_json, render_markdown)
from skills.cairo_genizah_research.scripts.normalize_shelfmark import normalize
from skills.cairo_genizah_research.scripts.stage import merge_results


# ---------------------------------------------------------------------------
# SKILL-04: Honesty annotation tests
# ---------------------------------------------------------------------------

def test_honesty_annotation_pgp_full_returns_empty():
    """pgp_transcription text_source = 'full' per R2 mapping — no annotation."""
    browse = load_fixture("browse_pgp_full.json")
    result = honesty_annotation(browse)
    assert result == ""


def test_honesty_annotation_snippet_appends_text_warning():
    """snippet text_source triggers (full text unavailable; based on snippet of N chars)."""
    browse = load_fixture("browse_snippet.json")
    result = honesty_annotation(browse)
    assert "(full text unavailable; based on snippet of" in result


def test_honesty_annotation_includes_char_count():
    """Char count in annotation equals len(browse['text'])."""
    browse = load_fixture("browse_snippet.json")
    result = honesty_annotation(browse)
    n = len(browse["text"])
    assert f"snippet of {n} chars" in result


def test_honesty_annotation_no_image_appends_image_warning():
    """image.url=null and sources=[] triggers (no image available)."""
    browse = load_fixture("browse_no_image.json")
    result = honesty_annotation(browse)
    assert "(no image available)" in result


def test_honesty_annotation_text_source_none_treated_as_not_full():
    """text_source='none' is not 'pgp_transcription' — must get honesty annotation."""
    browse = {"text_source": "none", "text": "", "image": {"url": "/x", "sources": []}}
    result = honesty_annotation(browse)
    assert "(full text unavailable" in result


def test_honesty_annotation_maps_pgp_transcription_as_full_per_R2():
    """Locks R2 decision: pgp_transcription → full; NO 'full text unavailable' annotation.

    Phase 79 D-10 enum is pgp_transcription|snippet|none — no 'full' value.
    Skill maps pgp_transcription → 'full' per planner decision (RESEARCH.md §4, R2).
    """
    browse = load_fixture("browse_pgp_full.json")
    assert browse["text_source"] == "pgp_transcription", "fixture must use pgp_transcription"
    result = honesty_annotation(browse)
    assert "full text unavailable" not in result


@pytest.mark.parametrize("text_source", ["fgp_edition", "pgp_edition"])
def test_honesty_annotation_scholarly_edition_is_full_text(text_source):
    """A scholarly edition read with browse version= (text_source fgp_edition /
    pgp_edition) is that edition's whole text: no snippet annotation. Before the
    fix only pgp_transcription counted, so an edition was labelled a snippet."""
    browse = load_fixture("browse_fgp_edition.json")
    browse["text_source"] = text_source
    assert honesty_annotation(browse) == ""


def test_honesty_annotation_unknown_text_source_is_not_full():
    """A value the skill does not know is treated as a snippet, never as full text."""
    browse = load_fixture("browse_fgp_edition.json")
    browse["text_source"] = "something_new"
    assert "(full text unavailable" in honesty_annotation(browse)


# ---------------------------------------------------------------------------
# Library attribution: search/parallels items carry `library: {code, name}`;
# they have no `metadata` key (docs/SEARCH_API.md, "Response item fields").
# ---------------------------------------------------------------------------

def _ranked(fixture: str) -> list[dict]:
    candidates = []
    for item in load_fixture(fixture)["results"]:
        assert "metadata" not in item, "a search/parallels item has no metadata key"
        candidates.append({**item, "_tier": "A", "_matched_phrases": ["ויאמר משה"],
                           "_justification": "j",
                           "_browse_response": load_fixture("browse_pgp_full.json")})
    return candidates


@pytest.mark.parametrize("fixture", ["search_response.json", "parallels_response.json"])
def test_render_markdown_reads_library_from_result(fixture):
    out = render_markdown(_ranked(fixture))
    assert "- **Library:** Cambridge University Library" in out
    assert "- **Library:** Jewish Theological Seminary" in out
    assert "(unknown library)" not in out


@pytest.mark.parametrize("fixture", ["search_response.json", "parallels_response.json"])
def test_render_json_reads_library_from_result(fixture):
    rows = json.loads(render_json(_ranked(fixture)))
    assert [r["library"] for r in rows] == ["Cambridge University Library",
                                            "Jewish Theological Seminary"]


def test_render_library_falls_back_to_code():
    candidate = {"uid": "U1", "shelfmark": "T-S 12.123", "library": {"code": "CUL", "name": None},
                 "locator": {"sys_id": "990001234560205171"}}
    assert "- **Library:** CUL" in render_markdown([candidate])
    assert json.loads(render_json([candidate]))[0]["library"] == "CUL"


def test_render_library_unknown_only_when_absent():
    candidate = {"uid": "U1", "shelfmark": "T-S 12.123",
                 "locator": {"sys_id": "990001234560205171"}}
    assert "(unknown library)" in render_markdown([candidate])
    assert json.loads(render_json([candidate]))[0]["library"] is None


# ---------------------------------------------------------------------------
# SKILL-05: Known-witness policy tests
# ---------------------------------------------------------------------------

def test_apply_known_witness_policy_flag_marks_known():
    """policy='flag' adds known_witness=True to matching candidates; others False."""
    candidates = [
        {"uid": "U1", "score": 0.9},
        {"uid": "U2", "score": 0.8},
        {"uid": "U3", "score": 0.7},
    ]
    known_uids = {"U2"}
    result = apply_known_witness_policy(candidates, known_uids, policy="flag")
    assert len(result) == 3
    assert result[1]["known_witness"] is True
    assert result[0]["known_witness"] is False
    assert result[2]["known_witness"] is False


def test_apply_known_witness_policy_exclude_drops_known():
    """policy='exclude' removes candidates whose uid is in known_uids."""
    candidates = [
        {"uid": "U1", "score": 0.9},
        {"uid": "U2", "score": 0.8},
        {"uid": "U3", "score": 0.7},
    ]
    known_uids = {"U2"}
    result = apply_known_witness_policy(candidates, known_uids, policy="exclude")
    assert len(result) == 2
    uids = [c["uid"] for c in result]
    assert "U2" not in uids


def test_apply_known_witness_policy_unknown_raises_valueerror():
    """Unknown policy string raises ValueError."""
    with pytest.raises(ValueError):
        apply_known_witness_policy([], set(), policy="foo")


# ---------------------------------------------------------------------------
# SKILL-05: Shelfmark normalization tests
# ---------------------------------------------------------------------------

def test_normalize_shelfmark_collapses_whitespace():
    """Double spaces and single space collapse to the same normalized form."""
    assert normalize("T-S  12.123") == normalize("T-S 12.123")


def test_normalize_shelfmark_strips_ms_prefix():
    """'MS ' prefix is stripped before comparison."""
    assert normalize("MS T-S 12.123") == normalize("T-S 12.123")


def test_normalize_shelfmark_idempotent():
    """Applying normalize twice yields the same result as applying it once."""
    for s in ["T-S 12.123", "ENA-MS 1234", "MS Heb c 57"]:
        assert normalize(normalize(s)) == normalize(s)


# ---------------------------------------------------------------------------
# SKILL-02: merge-by-uid staged discovery tests
# ---------------------------------------------------------------------------

def _make_result(uid: str, score: float = 0.5) -> dict:
    return {"uid": uid, "score": score, "snippet": f"snippet for {uid}"}


def test_merge_by_uid_aggregates_phrase_count():
    """uid appearing in 2 of 3 phrase lists gets _phrase_count=2; single-list uid gets 1."""
    phrase_results = [
        [_make_result("U1", 0.9), _make_result("U2", 0.7)],
        [_make_result("U1", 0.8)],
        [_make_result("U3", 0.6)],
    ]
    merged = merge_results(phrase_results)
    by_uid = {c["uid"]: c for c in merged}
    assert by_uid["U1"]["_phrase_count"] == 2
    assert by_uid["U2"]["_phrase_count"] == 1


def test_merge_by_uid_assigns_tier_a_for_3plus_phrases():
    """3+ phrase appearances → tier A; 2 → B; 1 → C."""
    phrase_results = [
        [_make_result("U1", 0.9)],
        [_make_result("U1", 0.8)],
        [_make_result("U1", 0.7)],
        [_make_result("U2", 0.6)],
        [_make_result("U2", 0.5)],
        [_make_result("U3", 0.4)],
    ]
    merged = merge_results(phrase_results)
    by_uid = {c["uid"]: c for c in merged}
    assert by_uid["U1"]["_tier"] == "A"
    assert by_uid["U2"]["_tier"] == "B"
    assert by_uid["U3"]["_tier"] == "C"


def test_merge_by_uid_sorts_by_phrase_count_desc_then_score():
    """Results sorted by descending _phrase_count; ties broken by descending score."""
    phrase_results = [
        [_make_result("U_low", 0.9), _make_result("U_high", 0.5)],
        [_make_result("U_high", 0.6)],
    ]
    merged = merge_results(phrase_results)
    assert merged[0]["uid"] == "U_high", "U_high appeared in 2 phrases; should rank first"
    assert merged[1]["uid"] == "U_low"


def _manuscript_result(sys_id: str, score: float = 0.5) -> dict:
    """A title, shelfmark or catalog result: one per manuscript, uid empty."""
    return {"uid": "", "score": score, "snippet": f"record {sys_id}",
            "locator": {"sys_id": sys_id, "volume_ie": None, "p_num": None}}


def test_merge_keeps_manuscript_results_without_uid():
    """Catalog, title and shelfmark results have an empty uid; merging by uid alone
    dropped every one of them, so stage.py returned no candidates and no error."""
    for mode in ("catalog", "title", "shelfmark"):
        merged = merge_results([
            [_manuscript_result("990001"), _manuscript_result("990002")],
            [_manuscript_result("990001")],
        ], mode)
        by_sys_id = {c["locator"]["sys_id"]: c for c in merged}
        assert set(by_sys_id) == {"990001", "990002"}, mode
        assert by_sys_id["990001"]["_phrase_count"] == 2, mode
        assert by_sys_id["990001"]["_tier"] == "B", mode
        assert by_sys_id["990001"]["uid"] == "", mode


@pytest.mark.parametrize("mode", ["exact", "variants", "responsa", "fuzzy"])
def test_unplaced_text_matches_are_never_merged_by_sys_id(mode):
    """A text result with uid null is a match the server could not place on a page;
    two in one manuscript may be different places, so each stays its own candidate
    (not dropped, and not one Tier B candidate)."""
    unplaced = {"uid": None, "score": 0.5,
                "locator": {"sys_id": "990001", "volume_ie": None, "p_num": None}}
    merged = merge_results([[dict(unplaced)], [dict(unplaced)]], mode)
    assert [(c["_phrase_count"], c["_tier"]) for c in merged] == [(1, "C"), (1, "C")]


def test_merge_skips_an_item_that_names_nothing():
    nothing = {"uid": "", "score": 1.0, "locator": {"sys_id": None}}
    assert merge_results([[nothing]], "catalog") == []
    assert merge_results([[nothing]], "exact") == []


@pytest.mark.parametrize("text_source", ["fgp_translation", "pgp_translation"])
def test_honesty_annotation_a_translation_is_not_the_manuscripts_words(text_source):
    """A translation is whole text, but never the manuscript's own words: its own note,
    never the snippet's, never none."""
    browse = {"text": "To my lord and master", "text_source": text_source,
              "image": {"url": "https://x/y.jpg", "sources": []}}
    assert honesty_annotation(browse) == "(a modern translation, not the manuscript's words)"


def test_a_phrase_found_only_in_a_translation_is_never_counted():
    """A result whose `sources` are all translations is listed apart (_translation_matches)
    and never counted as a phrase of the manuscript; a page found only that way is tier T,
    after C."""
    page = {"uid": "IE1_P1_FL1", "locator": {"sys_id": "990001"}, "score": 9.0}
    other = {"uid": "IE2_P1_FL2", "locator": {"sys_id": "990002"}, "score": 1.0}
    merged = merge_results([
        [{**page, "sources": ["automatic"], "snippet": "a"}, {**other, "sources": ["pgp_translation"],
                                                               "snippet": "t"}],
        [{**page, "sources": ["fgp_translation", "pgp_translation"], "snippet": "b"}],
    ])
    first, second = merged
    assert first["uid"] == "IE1_P1_FL1" and first["_phrase_count"] == 1 and first["_tier"] == "C"
    assert first["_matched_phrases"] == ["a"] and first["_translation_matches"] == ["b"]
    assert second["uid"] == "IE2_P1_FL2" and second["_phrase_count"] == 0 and second["_tier"] == "T"
    assert second["_translation_matches"] == ["t"]


def test_a_page_that_also_matched_in_its_own_text_counts():
    """A translation among other sources does not make the match a translation's alone."""
    item = {"uid": "IE1_P1_FL1", "locator": {"sys_id": "990001"},
            "sources": ["pgp_edition", "pgp_translation"], "snippet": "a"}
    (merged,) = merge_results([[item]])
    assert merged["_phrase_count"] == 1 and merged["_tier"] == "C"
