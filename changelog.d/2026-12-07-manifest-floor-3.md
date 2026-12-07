## [Unreleased] -- Desktop: the update list's floor raised to 3 (desktop, branch `claude/manifest-floor-3-1796659591`)

- **`MIN_MANIFEST_SEQUENCE` is now 3** (`shared/data_signing_keys.py`), the sequence of the newest
  signed research-data list, published so far on the `data-test` prerelease;
  `tests/fixtures/data_manifest_latest.json` records it. The list the release puts on `data-latest`
  is this one or a later one (each list is built on the one before), so the app never refuses it;
  a later one raises the floor again at the release. A computer with no saved list state
  (deleted or damaged) now refuses any list older than 3, so an old list cannot be replayed to it.
  `scripts/check_thin_bundle.py --source` passes on this checkout.
