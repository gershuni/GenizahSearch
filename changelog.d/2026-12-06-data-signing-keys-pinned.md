## [Unreleased] -- Desktop: the two keys that sign the research-data list are pinned (desktop, branch `claude/pin-data-signing-keys`)

- **The app now trusts the update list's two publishing keys** (`shared/data_signing_keys.py`):
  `gs-data-1`, the primary, and `gs-data-2`, the offline backup (decision 0012). A list signed by
  either is accepted; any other is refused. Until the first signed list is published, the Data
  Manager reads "the update list is unavailable right now" instead of "this version of the app
  cannot download data updates". `MIN_MANIFEST_SEQUENCE` stays 0 until then: the release step
  that publishes the first list raises it (`scripts/sign_data_manifest.py --write-floor`).
