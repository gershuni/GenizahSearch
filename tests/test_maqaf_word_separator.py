# -*- coding: utf-8 -*-
"""The maqaf, paseq and sof pasuq separate words; they are not points to delete.

``strip_nikud`` deleted all of U+0591-U+05CF, and four characters in that block are word
separators: maqaf U+05BE, paseq U+05C0, sof pasuq U+05C3 and nun hafukha U+05C6. So
``אל־משה`` became the one word ``אלמשה``, which matches neither word and not the same phrase
written with a space. Fixed in ``shared/text_normalize.py`` (2026-12-05):

- ``strip_nikud`` turns a run of separators into one space and deletes only the marks;
- ``strip_nikud_joining_words`` is the old behaviour, kept where an index or a cache was
  built with it (Lab fingerprints, the editions index, the novelty gate's cache key);
- Composition Search reads ``אל־משה`` as two words (``composition_windows.composition_tokens``);
- My Library stores the two words, at ``extraction_format_version`` 4, and an existing
  library picks that up only through a manual "Re-index All".
"""
from __future__ import annotations

import os
import re
import sqlite3

import pytest

from shared.text_normalize import (
    NIKUD_PATTERN,
    WORD_SEPARATORS,
    separate_words,
    strip_nikud,
    strip_nikud_joining_words,
)

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

MAQAF_TEXT = "על־פי הדבר׃ אל־משה"


# --- the function ---------------------------------------------------------------------------

@pytest.mark.parametrize("text,expected", [
    (MAQAF_TEXT, "על פי הדבר אל משה"),
    ("עַל־פִּי", "על פי"),                                  # points and maqaf together
    ("וַיֹּאמֶר ׀ אֱלֹהִים", "ויאמר אלהים"),                  # paseq between spaces: one space
    ("על ־ פי", "על פי"),
    ("א ׆ ב", "א ב"),                                       # nun hafukha separates too
    ("א׆ב", "א ב"),
    ("הדבר׃\nאל־משה", "הדבר\nאל משה"),                      # line breaks kept, no stray space
    ("הַדָּבָר׃", "הדבר"),
    ("׃ראש", "ראש"),
    ("(על־פי)", "(על פי)"),
    ("הדבר׃)", "הדבר)"),                                    # beside punctuation: no space
    ("א־־ב", "א ב"),
    ("שלום עולם", "שלום עולם"),                             # nothing to do
    ("", ""),
])
def test_strip_nikud_keeps_words_apart_at_the_separators(text, expected):
    assert strip_nikud(text) == expected


def test_strip_nikud_still_deletes_every_mark():
    marks = ("֑֥֯"            # cantillation
             "ְִָֻּ"  # points, dagesh
             "ֽֿׁׂ"        # meteg, rafe, shin and sin dots
             "ׇׅׄ")             # upper and lower dots, qamats qatan
    assert strip_nikud("א" + marks + "ב") == "אב"
    assert not NIKUD_PATTERN.search(strip_nikud("בְּרֵאשִׁ֖ית בָּרָ֣א ׀ עַל־פְּנֵ֥י׃"))


# A gap of several separators, or with a point inside, is still one gap. `before` is what
# a version that judged each separator run before the points were gone returned.
@pytest.mark.parametrize("text,before,expected", [
    ("א ־ ־ ב", "א  ב", "א ב"),    # two separators with a space between: one gap
    ("א־ְ־ב", "א  ב", "א ב"),       # a point between two separators: one gap
    ("א־ְ", "א ", "א"),             # a point after a final separator: still the end
    ("א ־ )", "א )", "א )"),       # beside punctuation where the text had a space: kept
])
def test_a_whole_gap_becomes_one_space_or_none(text, before, expected):
    assert strip_nikud(text) == expected


_LEFT = ["", "\n", "א", "אְ", ")"]
_RIGHT = ["", "\n", "ב", "ְב", "("]
_GAP_PIECES = [" ", "\t", "\u05BE", "\u05C0", "\u05C3", "\u05C6", "\u05B0", "\u0591"]


def _gaps(max_len=4):
    import itertools
    for n in range(1, max_len + 1):
        for gap in itertools.product(_GAP_PIECES, repeat=n):
            gap = "".join(gap)
            if any(ch in gap for ch in WORD_SEPARATORS):
                yield gap


def test_the_gap_rule_over_generated_inputs():
    """Every gap of separators, spaces, tabs and marks (up to 4 pieces) between every kind
    of neighbour becomes exactly: nothing at a line edge; one space between two letters;
    beside punctuation, one space if the gap held a space or tab, else nothing."""
    checked = 0
    for gap in _gaps():
        spaced = " " in gap or "\t" in gap
        for left in _LEFT:
            for right in _RIGHT:
                bare_left, bare_right = left.replace("\u05B0", ""), right.replace("\u05B0", "")
                if bare_left in ("", "\n") or bare_right in ("", "\n"):
                    middle = ""
                elif bare_left == "א" and bare_right == "ב":
                    middle = " "
                else:
                    middle = " " if spaced else ""
                assert strip_nikud(left + gap + right) == bare_left + middle + bare_right, \
                    (left, gap, right)
                checked += 1
    assert checked > 50_000


def test_geresh_and_gershayim_are_untouched():
    for text in ("ר׳ משה", "רמב״ם", "צ׳ מאן"):
        assert strip_nikud(text) == text
        assert strip_nikud_joining_words(text) == text


def test_the_old_behaviour_is_kept_byte_for_byte_under_its_own_name():
    """What strip_nikud returned before 2026-12-05, pinned literally."""
    assert strip_nikud_joining_words(MAQAF_TEXT) == "עלפי הדבר אלמשה"
    assert strip_nikud_joining_words("וַיֹּאמֶר ׀ אֱלֹהִים") == "ויאמר  אלהים"
    assert strip_nikud_joining_words("א׆ב") == "אב"
    old = re.compile("[֑-׏]")
    sample = "".join(chr(c) for c in range(0x0590, 0x0600)) + " על־פי׃\n"
    assert strip_nikud_joining_words(sample) == old.sub("", sample)


def test_separate_words_keeps_the_length_and_what_it_is_told_to_keep():
    text = "על־פי׃ ׀ א׆ב"
    out = separate_words(text)
    assert len(out) == len(text)
    assert not any(ch in out for ch in WORD_SEPARATORS)
    assert separate_words("על־פי׃", keep="׃") == "על פי׃"


# --- Composition Search ---------------------------------------------------------------------

def test_composition_tokens_split_at_the_maqaf_with_positions_in_the_original():
    from shared.composition_windows import composition_tokens
    tokens, positions = composition_tokens("אל־משה")
    assert tokens == ["אל", "משה"]
    assert positions == [(0, 2), (3, 6)]
    tokens, positions = composition_tokens("וַיְדַבֵּר יְהוָה אֶל־מֹשֶׁה׃")
    assert tokens == ["וידבר", "יהוה", "אל", "משה"]
    assert ["וַיְדַבֵּר יְהוָה אֶל־מֹשֶׁה׃"[s:e] for s, e in positions][2:] == ["אֶל", "מֹשֶׁה"]


def test_a_chunk_with_a_maqaf_reads_as_the_same_words_written_with_a_space():
    from shared.composition_windows import composition_tokens
    assert composition_tokens("ויאמר יהוה אל־משה לאמר")[0] == \
        composition_tokens("ויאמר יהוה אל משה לאמר")[0]


def test_standard_notices_count_the_maqaf_words_as_two():
    from shared.composition_windows import TEXT_SHORTER, standard_notices
    notices = standard_notices("אל־משה לאמר", chunk_size=5)
    shorter = [n for n in notices if n.get("code") == TEXT_SHORTER]
    assert shorter and shorter[0]["words"] == 3, notices


def _chunks_queried(text):
    from test_comp_corpus_scope import _build_search_engine
    engine = _build_search_engine()
    engine.search_composition_logic(text, chunk_size=4, max_freq=1000, mode="variants",
                                    corpus_scope="genizah")
    return [call.args[0] for call in engine.build_tantivy_query.call_args_list]


def test_the_standard_engine_queries_the_same_chunks_for_maqaf_and_space():
    with_maqaf = _chunks_queried("וידבר יהוה אל־משה לאמר דבר אל בני ישראל")
    with_space = _chunks_queried("וידבר יהוה אל משה לאמר דבר אל בני ישראל")
    assert with_maqaf == with_space
    assert ["וידבר", "יהוה", "אל", "משה"] in with_maqaf
    assert not any("אלמשה" in chunk for chunk in with_maqaf)


def _stats_the_search_reports(text, *, lab=False, **settings):
    """The boundary stats a composition run computes for *text* (standard or Lab engine)."""
    from unittest.mock import patch
    import genizah_core
    from test_comp_corpus_scope import _build_lab_engine, _build_search_engine
    seen, original = {}, genizah_core.get_boundary_stats

    def spy(*a, **k):
        seen["stats"] = original(*a, **k)
        return seen["stats"]
    with patch.object(genizah_core, "get_boundary_stats", spy):
        if lab:
            _build_lab_engine().lab_composition_search(text, mode="variants", corpus_scope="genizah",
                                                       **settings)
        else:
            _build_search_engine().search_composition_logic(text, max_freq=1000, mode="variants",
                                                            corpus_scope="genizah", **settings)
    return seen["stats"]


def test_boundaries_count_the_words_the_tokens_came_from():
    """A boundary after the 4th word stays after the 4th word when a maqaf comes before it."""
    stats = _stats_the_search_reports("א־ב ג ד. ה ו ז ח ט", chunk_size=4, boundary_delimiter=".",
                                      min_delimiter_distance=1)
    assert stats["boundaries"] == [3]


# Both apps' pre-search previews once passed the raw text to get_boundary_stats, and so
# counted other words for maqaf text than the search did.
_THREE_LINES = "\n".join(["אל־משה אמר"] * 3)


def test_the_preview_counts_what_the_standard_search_counts():
    from genizah_core import get_boundary_stats
    preview = get_boundary_stats(_THREE_LINES, "\n", 4, 3)  # what both previews call, Lab off
    search = _stats_the_search_reports(_THREE_LINES, chunk_size=4, boundary_delimiter="\n",
                                       min_delimiter_distance=3)
    assert (search["boundary_count"], search["crossing_chunk_count"]) == (2, 3)
    assert preview == search


def test_the_lab_preview_and_lab_search_still_read_a_maqaf_word_as_one():
    from genizah_core import get_boundary_stats
    preview = get_boundary_stats(_THREE_LINES, "\n", 4, 3, lab=True)
    search = _stats_the_search_reports(_THREE_LINES, lab=True, chunk_size=4,
                                       boundary_delimiter="\n", min_delimiter_distance=3)
    assert preview["boundary_count"] == search["boundary_count"] == 1


@pytest.mark.parametrize("path,flag", [
    ("web/pages/parallels.py", "lab=bool(lab_mode.value)"),
    ("genizah_app.py", "lab=lab_on"),
])
def test_both_previews_tell_get_boundary_stats_which_engine_runs(path, flag):
    with open(os.path.join(REPO, path), encoding="utf-8") as fh:
        calls = [ln for ln in fh if "get_boundary_stats(text" in ln]
    assert calls and all(flag in ln for ln in calls), calls


# --- My Library -----------------------------------------------------------------------------

def _indexer_with_one_page(tmp_path, text):
    from test_local_pdf_nikud_strip import _make_indexer, _setup_folder_and_file
    indexer, db_path = _make_indexer(tmp_path)
    folder = str(tmp_path / "docs")
    os.makedirs(folder, exist_ok=True)
    folder_id, _ = _setup_folder_and_file(indexer, db_path, "TEST-MAQAF-001", folder, "t.txt")
    indexer._write_page_doc("TEST-MAQAF-001", 1, text, "Maqaf", folder_id)
    indexer._writer.commit()
    indexer._index.reload()
    return indexer, db_path


def test_my_library_stores_the_two_words_and_version_4(tmp_path):
    from shared.local_indexer import EXTRACTION_FORMAT_VERSION, decompress_cached_text
    assert EXTRACTION_FORMAT_VERSION == 4
    indexer, db_path = _indexer_with_one_page(tmp_path, "וַיְדַבֵּר יְהוָה אֶל־מֹשֶׁה׃\nלֵּאמֹר")
    try:
        conn = sqlite3.connect(db_path)
        blob, version = conn.execute(
            "SELECT cached_text, extraction_format_version FROM local_pages").fetchone()
        conn.close()
        assert decompress_cached_text(blob) == "וידבר יהוה אל משה\nלאמר"
        assert version == 4
        searcher = indexer._index.searcher()
        for words in ('"אל משה"', "משה"):
            query = indexer._index.parse_query(words, ["content"])
            assert searcher.search(query, 10).count == 1, words
        assert searcher.search(indexer._index.parse_query("אלמשה", ["content"]), 10).count == 0
    finally:
        indexer.close()


def test_nothing_re_extracts_a_version_3_library_on_its_own():
    """The version is written by the extractor only; no migration step rewrites old rows."""
    import inspect
    import shared.local_indexer_migrations as migrations
    source = inspect.getsource(migrations)
    assert "UPDATE local_pages" not in source
    assert "extraction_format_version =" not in source.replace("extraction_format_version ==", "")


def test_the_change_is_announced_with_re_index_all():
    """The entry was a changelog.d fragment until 12.0.0 folded it into CHANGELOG.md's section."""
    with open(os.path.join(REPO, "CHANGELOG.md"), encoding="utf-8") as fh:
        changelog = fh.read()
    section = changelog[changelog.index("## [12.0.0]"):changelog.index("## [11.6.1]")]
    assert "Re-index All" in section and "אנדקס מחדש הכל" in section
    with open(os.path.join(REPO, "CLAUDE.md"), encoding="utf-8") as fh:
        assert "LOCAL extractor is at `extraction_format_version` 4" in fh.read()


# --- class (c): behaviour unchanged where an index or a cache was built with it -------------

def test_lab_fingerprints_still_join_at_the_maqaf():
    from genizah_core import encode_word_shmidman, text_to_fingerprint
    assert encode_word_shmidman("אל־משה") == encode_word_shmidman("אלמשה")
    assert " " not in encode_word_shmidman("אֶל־מֹשֶׁה")
    assert text_to_fingerprint("אל־משה לאמר") == text_to_fingerprint("אלמשה לאמר")


def test_lab_composition_still_reads_a_maqaf_word_as_one():
    from unittest.mock import patch
    import shared.lab_engine as lab
    from test_comp_corpus_scope import _build_lab_engine
    counts = []
    real = lab.plan_windows

    def spy(n, *a, **k):
        counts.append(n)
        return real(n, *a, **k)
    with patch.object(lab, "plan_windows", spy):
        _build_lab_engine().lab_composition_search(
            "וידבר יהוה אל־משה לאמר דבר אל בני", mode="variants", chunk_size=4,
            corpus_scope="genizah")
    assert counts == [7]


def test_editions_fold_is_unchanged():
    from shared.editions_indexer import search_fold
    assert search_fold("עַל־פִּי הַדָּבָר׃ אמר ׀ לו") == "על פי הדבר אמר  לו"
    assert search_fold("א׃ב") == "אב"


def test_novelty_normalization_and_its_pinned_hash_are_unchanged():
    from shared.discovery_novelty import INPUT_NORMALIZATION_SHA256, normalize_free_text
    assert normalize_free_text("פירוש עַל־פִּי הַדָּבָר׃") == "פירוש עלפי הדבר"
    assert INPUT_NORMALIZATION_SHA256 == (
        "447f8fc7aa9bbb2c25c9db946de94b1ed236f561141e7a81e3478f3d430f2e50")


# --- FGP: both sides at run time ------------------------------------------------------------

def test_fgp_contains_check_matches_a_maqaf_source_with_a_spaced_phrase():
    from shared.fgp_service import _heb_letter_count, _heb_token_set, _normalize_for_contains
    assert "על פי" in _normalize_for_contains("ויעש עַל־פִּי הַדָּבָר")
    assert _normalize_for_contains("על־פי") == _normalize_for_contains("על פי")
    assert _heb_token_set("עַל־פִּי") == {"על", "פי"}
    assert _heb_letter_count("עַל־פִּי הַדָּבָר׃") == 8
