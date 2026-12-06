# 0008 -- Root data assets stay where `Config` and the spec resolve them

- **Status:** binding until the root-finder consolidation, which is proposed but not done
- **Date:** 2026-09-18
- **Source:** [shared/config.py](../../shared/config.py) (`BASE_DIR` is two levels above the module
  and, un-frozen, `INTERNAL_DIR = BASE_DIR`; `Transcriptions.txt` and `AllGenizah_OLD.txt` are
  expected next to the executable) and the `datas` list in
  [GenizahSearchPro.spec](../../GenizahSearchPro.spec), which bundles by literal path.

## Decision

The root data assets stay at the repository root. `libraries.csv`, `oxford_full_db.json`,
`Help.html` and the transcription inputs (`Transcriptions.txt`, `AllGenizah_OLD.txt`) are resolved
by `shared/config.py`; `icon.ico`, `ie_volume_map.json`, `bodleian_master_index.csv` and
`libraries_translations.db` are bundled by literal path in the spec (and resolved at runtime by
`browse_map_utils.py`, `settings_dialogs.py`/`genizah_app.py` and `translation_service.py`
respectively); `cambridge_genizah.json` is resolved by the `scripts/` and tests that read it,
relative to the repo root. Eight `shared/*_service.py` modules also walk up to five parents until they find
`libraries.csv` and treat that directory as the project root, so the file doubles as a sentinel
(seven in a helper named `_find_project_root`, one inlined in `puzzle_image_service.py`).

## Why

Three independent mechanisms resolve these paths (`Config`, the spec, the per-module root finders).
Moving an asset means changing all three in one commit and re-verifying the frozen build. That is a
consolidation project, not a tidy-up.

## Consequences

- A new data asset goes under a named data directory with a `Config` attribute, not at the root.
- Consolidating the eight root finders and the `"GenizahSearchPro"` literals onto
  `shared/config.py` has been proposed but not done; until then, moving any listed asset is out of scope.
- `.gitignore` rules still match two of these tracked files (`bodleian_master_index.csv`,
  `GenizahSearchPro.spec`); they stay in the repository because they are already tracked; since
  2026-09-18 `.gitignore` ends with explicit negations for them, so a deleted-and-recreated copy,
  or a clean clone, can re-add them (`git check-ignore --no-index -q <path>` exits 1).
- Since [decision 0013](0013-thin-installer.md) the spec no longer bundles
  `bodleian_master_index.csv` (no reader) or `libraries_translations.db` (it reaches the desktop
  through the signed data list); both stay at the root, and `libraries.csv` stays in the bundle as
  the catalogue and the root finders' sentinel.
- One-off reports are not root assets. Since 2026-12-06 `char_merges_report.xlsx` (the input of the
  generated `shared/unified_variants.py`), `fist_gap_rows.csv`, `fist_gap_manifest.txt`,
  `fist_gap_ambiguous_titles.txt`, the pipeline reports under `reports/` and the PGP import reports
  under `pgp_data/` are kept in the private repository at the same paths and are ignored here. The
  scripts and tests that read one find it through `scripts/private_repo.py` (`GENIZAH_PRIVATE_DIR`,
  else the private checkout beside the main one); a test whose input is absent skips and says so.
  `reports/leading_zero_collisions.csv` stays tracked: `shared/shelfmark_bridge.py` reads it at
  runtime.

## Supersedes

Nothing.

## Enforced by

[shared/config.py](../../shared/config.py) and [GenizahSearchPro.spec](../../GenizahSearchPro.spec)
by construction; the packaging smoke test once it runs against a fresh build.
