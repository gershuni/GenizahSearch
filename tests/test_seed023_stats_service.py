"""Homepage corpus stats (web/stats_service.py).

The five headline numbers are hardcoded constants; computing
them live caused a partial-load race. These tests pin the constants and verify the
live-regeneration path still matches for the DB-deterministic metrics.
"""

from __future__ import annotations

import os

import pytest

import web.stats_service as ss

_EXPECTED = {
    "manuscripts": 255_723,
    "catalog_entries": 731_354,
    "images": 1_019_886,
    # 27,424 -> 27,593 on the 2026-09-22 PGP refresh: document_sources gained
    # 866 rows, of which these are the Edition-relation ones. 27,593 -> 33,046 with the
    # v9.11.0 FGP sidecar (2026-10-27): editions read from FGP's own files; 33,050 on its
    # 2026-10-28 rebuild (the Yerushalmi team's Word files add 4 manuscripts).
    # 33,050 -> 33,129 on the 2026-11-26 PGP refresh (upstream 8879d566): PGP editions
    # now reach 7,501 manuscripts (was 7,415), 79 of them not already counted from FGP.
    # 33,129 -> 33,190 on the 2026-12-26 PGP refresh (upstream be851097): PGP editions
    # now reach 7,568 manuscripts, 61 of them not already counted from FGP.
    # 33,190 -> 33,186 on 2026-12-31: four manuscripts were counted under each of their two records.
    "scholarly_transcriptions": 33_186,
    "automatic_transcriptions": 232_450,
}


def test_corpus_stats_are_the_expected_constants():
    s = ss.get_corpus_stats()
    assert s == _EXPECTED


def test_all_keys_present_and_positive():
    s = ss.get_corpus_stats()
    assert set(s.keys()) == set(_EXPECTED)
    assert all(v > 0 for v in s.values())


def test_renamed_key_scholarly_transcriptions():
    s = ss.get_corpus_stats()
    assert "scholarly_transcriptions" in s
    assert "scholarly_editions" not in s  # renamed


def test_returns_a_copy_not_the_shared_dict():
    s = ss.get_corpus_stats()
    s["manuscripts"] = 0
    assert ss.get_corpus_stats()["manuscripts"] == _EXPECTED["manuscripts"]


# --- live regeneration sanity: DB-deterministic metrics must match the constants ---

@pytest.mark.skipif(
    not (
        os.path.exists("fist_data/fjms_enrichment.db")
        and os.path.exists("nli_data/nli_crossref.db")
        and os.path.exists("pgp_data/pgp.db")
        # FGP is optional/gitignored, but scholarly_transcriptions (27,424) is defined
        # as PGP ∪ FGP — without it the count is PGP-only and would fail.
        and os.path.exists("fgp_data/fgp_transcriptions.db")
    ),
    reason="sidecar DBs absent (incl. optional FGP, required for the editions union)",
)
def test_live_db_metrics_match_constants():
    # These three are fully determined by the sidecars (no runtime state needed), so
    # a drift here means the hardcoded constants are stale and should be regenerated.
    assert ss._count_catalog_entries() == _EXPECTED["catalog_entries"]
    assert ss._count_image_records() == _EXPECTED["images"]
    assert ss._count_scholarly_transcriptions() == _EXPECTED["scholarly_transcriptions"]


@pytest.mark.skipif(
    not os.path.exists("libraries.csv"), reason="libraries.csv absent"
)
def test_manuscripts_count_works_headless():
    """compute_live_stats() must yield the real manuscripts count from a plain shell
    (no loaded web.state) via the libraries.csv fallback — not 0."""
    assert ss._count_manuscripts_from_csv() == _EXPECTED["manuscripts"]
    assert ss._count_manuscripts() == _EXPECTED["manuscripts"]
