## [Unreleased] -- One-off reports and unused scripts move to the private repository (ci, branch `claude/move-reports-archive-scripts`)

- The one-off report files are no longer tracked here: `char_merges_report.xlsx`,
  `fist_gap_rows.csv`, `fist_gap_manifest.txt`, `pgp_data/import_report.csv`,
  `pgp_data/full_import_report.txt` and the pipeline reports under `reports/`. They are kept in the
  private repository at the same paths and are gitignored here. `reports/leading_zero_collisions.csv`
  stays tracked, because `shared/shelfmark_bridge.py` reads it at runtime.
- The scripts that read a kept report find it through `scripts/private_repo.py` (new `private_file`
  and `require_file`): `audit_cudl_saved_work.py` (`--changes`), `generate_fist_gap_csv.py
  --validate-only` (`--csv`), `generate_synthetic_rows.py` (`--parent-shadow-path`; it now stops
  when the parent-shadow list is missing instead of synthesizing those containers again) and
  `scan_cudl_coverage_phase86.py` (warns when it is missing). `tests/test_fist_gap_fill.py` reads the
  gap files through `tests/private_records.py` and skips its file checks without them.
- 35 scripts that nothing used were moved to the private repository and dropped from
  `scripts/README.md`. Five scripts that no file names by its file name stay, because they are used
  by module name, as the runner's pytest plugin, or as the only definition of a live table.
- `tests/test_private_reports_moved.py` keeps the moved files out and the runtime gate in.
