## [Unreleased] -- The Data Manager and a signed research-data update list (desktop, branch `claude/desktop-data-manager`)

- **Data Manager** (Settings → General → Data & Index → "Manage data...", and "Open Data Manager"
  in the update offer): one row for the search index and each database the app reads (PGP,
  FJMS, visual similarity, NLI cross-reference, FGP transcriptions, catalogue text, shelf tree,
  title translations), with what it gives, the installed version, where it comes from
  (bundled, downloaded, built here or missing), its size and a status. A missing database reads
  "Install … data"; actions are install, update, repair, remove (only a downloaded copy, back
  to the one the app came with) and check (a full integrity check, in the background). The
  search index row offers the local build from Transcriptions.txt.
- **Signed update list.** The app now downloads research data only from
  `data-manifest-<seq>.signed.json` on the `data-latest` release, signed with a key whose public
  half is pinned in the app (`shared/data_signing_keys.py`; decision 0012). A list that does not
  verify, or is older than one already accepted, offers nothing and the installed data stays.
  An update never installs an older version than the installed one. Databases can be offered
  in parts and compressed with zstd. Builds with no key pinned refuse every list until the
  publisher runs `scripts/data_signing_keygen.py` and pins the keys.
- **Publishing scripts** (run by the publisher, never from a development container):
  `build_data_manifest.py`, `sign_data_manifest.py`, `publish_data_release.py` (+ `.ps1`; assets
  first, the list after them, pruning last, safe to re-run), `verify_data_release.py`.
- `cryptography` is now a direct requirement (it was already installed with the pinned set).
- **The search index as a download.** The Data Manager's search index row downloads a prebuilt
  index (`main-index` in the signed list; parts on the release `index-<version>`) in resumable
  parts, checks every file, its build record and its fit with this build (format, schema,
  analyzers, tantivy, builder), and swaps it in while searching goes on (once no search reads
  the old one); an interrupted download leaves the index you had. The local build from
  Transcriptions.txt stays as fallback and repair, and the corpus itself can be listed as a
  download (CC BY). With no index at all, Search is turned off with the reason and the startup
  question offers the download or the build.
- **Build record.** Every index build now writes `tantivy_db/index_provenance.json` (what built
  it, from which corpus and catalogue, its document count); `scripts/build_index_package.py`
  packages only an index whose record agrees with it and with the checkout. Indexes built
  before keep working; they are packaged after a rebuild.
- Pick from the shelf now shows when its tree is switched on but missing, and offers to install
  it; Settings lists a missing PGP, FJMS or NLI source with an "Install … data" button.
