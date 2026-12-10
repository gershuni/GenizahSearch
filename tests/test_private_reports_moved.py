"""One-off reports and unused scripts are kept in the private repository, not here.

Guards four things:
  * the moved report files are neither tracked nor trackable by accident (each is ignored);
  * ``reports/leading_zero_collisions.csv`` stays tracked: ``shared/shelfmark_bridge.py``
    reads it at runtime to keep colliding CUDL keys out of the alias index;
  * the scripts that read a moved report find it in the private checkout through
    ``scripts/private_repo.py`` (``GENIZAH_PRIVATE_DIR``), and say so when it is absent
    rather than silently reading nothing;
  * the archived scripts stay out of ``scripts/``, and the ones still used stay in.
"""
from __future__ import annotations

import csv
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent

MOVED_REPORTS = (
    "char_merges_report.xlsx",
    "fist_gap_rows.csv",
    "fist_gap_manifest.txt",
    "pgp_data/import_report.csv",
    "pgp_data/full_import_report.txt",
    "reports/cudl_coverage.md",
    "reports/cudl_coverage_post_phase86.csv",
    "reports/cudl_full_normalization_collisions.csv",
    "reports/cudl_orphans_all_post_phase86.csv",
    "reports/cudl_orphans_with_neighbor_post_phase86.csv",
    "reports/cudl_resolution_changes_2026-10-29.csv",
    "reports/preflight_dryrun_phase86.txt",
    "reports/scan_cudl_orphans_post_phase86.txt",
    "reports/synthetic_ambiguity_residue.csv",
    "reports/synthetic_coverage.md",
    "reports/synthetic_parent_shelfmarks.csv",
)

RUNTIME_GATE = "reports/leading_zero_collisions.csv"

# Maintainer-only files outside scripts/, kept in the private repository at the same paths.
MOVED_FILES = (
    ".claude/skills/release/SKILL.md",
    "deploy.bat",
    "tests/test_deploy_sidecar_gate_python.py",
)

ARCHIVED_SCRIPTS = (
    "audit_shelfmark_tree.py",
    "bench_passage_concurrency.py",
    "build_cudl_baseline_resolved.py",
    "build_fgp_query_set.py",
    "cleanup_duplicate_lists.py",
    "create_admin.py",
    "create_og_image.py",
    "debug_full_gui.py",
    "debug_ts_ns_158_112_image_alignment.py",
    "delete_corrections.py",
    "deploy_arabic_sidecar.ps1",
    "deploy_blau_sidecar.ps1",
    "deploy_catalog_text_sidecar.ps1",
    "deploy_editions_index.ps1",
    "deploy_fgp_sidecar.ps1",
    "deploy_friedman_sidecar.ps1",
    "deploy_pgp_sidecar.ps1",
    "deploy_shelfmark_tree_sidecar.ps1",
    "discovery_v4_catalog_audit.py",
    "discovery_v4_verify_reference.py",
    "export_translation_audit_sample.py",
    "extract_library_codes.py",
    "fgp_docx_structure_census.py",
    "fgp_nuscha_hidden_layer.py",
    "fix_missing_library_codes.py",
    "generate_multichar_pairs.py",
    "import_base_versions.py",
    "index_transcriptions_offsets.py",
    "measure_span_rarity.py",
    "multichar_pairs.py",
    "persist_candidate_lists.py",
    "phase86_apply.py",
    "phase86_inject_synthetic_to_main_db.py",
    "preview_background_removal.py",
    "promote_to_admin.py",
    "puzzle_local_helper.py",
    "rebrand.py",
    "repair_lost_transcriptions.py",
    "run_fgp_gate4_chooser_validation.ps1",
    "run_fgp_gate5_positions.ps1",
    "run_translate.py",
    "schedule_nightly_search_gate.ps1",
    "search_output_snapshot.py",
    "split_open_issues.ps1",
    "test_bg_removal_samples.py",
    "test_nli_fetch.py",
    "verify_newline_removal.py",
    "wait_for_http.py",
)

# Named by no other file, yet used: by import, as a pytest plugin, or as the only DDL of a live table.
KEPT_SCRIPTS = (
    "dictionary_search_indexes.py",
    "discovery_v4_common.py",
    "discovery_identification_eligibility.py",
    "create_discovery_suppressed_table.sql",
    "lane_plugin/genizah_lane_tmp_retention.py",
)


def _git(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)


@pytest.fixture(scope="module")
def tracked() -> set:
    proc = _git("ls-files")
    if proc.returncode != 0:
        pytest.skip("not a git checkout")
    return set(proc.stdout.splitlines())


@pytest.mark.parametrize("rel", MOVED_REPORTS)
def test_moved_report_is_not_tracked(tracked, rel):
    assert rel not in tracked, f"{rel} belongs in the private repository"


@pytest.mark.parametrize("rel", MOVED_REPORTS)
def test_moved_report_is_ignored(rel):
    proc = _git("check-ignore", "--no-index", "-q", rel)
    assert proc.returncode == 0, f"{rel} is not ignored, so a run that writes it could re-add it"


def test_runtime_collision_gate_stays_tracked(tracked):
    assert RUNTIME_GATE in tracked
    assert _git("check-ignore", "--no-index", "-q", RUNTIME_GATE).returncode == 1


@pytest.mark.parametrize("name", ARCHIVED_SCRIPTS)
def test_archived_script_is_gone(name):
    assert not (ROOT / "scripts" / name).exists(), f"scripts/{name} is archived in the private repository"


@pytest.mark.parametrize("rel", MOVED_FILES)
def test_moved_file_is_not_tracked(tracked, rel):
    assert rel not in tracked, f"{rel} is kept in the private repository"


@pytest.mark.parametrize("name", KEPT_SCRIPTS)
def test_used_script_is_kept(name):
    assert (ROOT / "scripts" / name).is_file()


def test_readme_lists_no_archived_script():
    text = (ROOT / "scripts" / "README.md").read_text(encoding="utf-8")
    listed = [name for name in ARCHIVED_SCRIPTS if f"`{name}`" in text]
    assert not listed, f"scripts/README.md still lists {listed}"


# ── Readers resolve through scripts/private_repo.py ──

def _write_parent_shadow(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["parent_shelfmark", "synthetic_sys_id", "inventory_id",
                    "real_child_count", "sample_real_children"])
        w.writerow(["T-S NS 161", "990000000000000000", "4242", "3", "T-S NS 161.1"])


def test_generate_synthetic_rows_reads_parent_shadow_from_private(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    _write_parent_shadow(tmp_path / "reports" / "synthetic_parent_shelfmarks.csv")
    from scripts import generate_synthetic_rows as gen
    assert gen._load_parent_shelfmark_set() == {"T-S NS 161"}


def test_generate_synthetic_rows_stops_without_parent_shadow(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    from scripts import generate_synthetic_rows as gen
    with pytest.raises(SystemExit, match="private repository"):
        gen._require_parent_shadow()


def test_scan_coverage_reads_parent_shadow_from_private(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    _write_parent_shadow(tmp_path / "reports" / "synthetic_parent_shelfmarks.csv")
    from scripts import scan_cudl_coverage_phase86 as scan
    assert scan._load_parent_shadow_inv_ids() == {4242}


def test_scan_coverage_warns_without_parent_shadow(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    from scripts import scan_cudl_coverage_phase86 as scan
    assert scan._load_parent_shadow_inv_ids() == set()
    assert "synthetic_parent_shelfmarks.csv" in capsys.readouterr().err


def test_audit_cudl_saved_work_reads_changes_from_private(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    path = tmp_path / "reports" / "cudl_resolution_changes_2026-10-29.csv"
    path.parent.mkdir(parents=True)
    path.write_text("sys_id,change\n99001,corrected\n99002,added\n", encoding="utf-8")
    from scripts import audit_cudl_saved_work as audit
    assert audit.changes_path() == path
    assert set(audit.load_changes(include_added=False)) == {"99001"}


def test_audit_cudl_saved_work_stops_without_changes(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    from scripts import audit_cudl_saved_work as audit
    with pytest.raises(SystemExit, match="private repository"):
        audit.load_changes(include_added=False)


def test_fist_gap_validation_reads_from_private(tmp_path, monkeypatch):
    monkeypatch.setenv("GENIZAH_PRIVATE_DIR", str(tmp_path))
    from scripts import generate_fist_gap_csv as gap
    assert gap.default_gap_csv() == tmp_path / "fist_gap_rows.csv"
