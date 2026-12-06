## [Unreleased] -- The installer carries the program, not the research data (desktop, branch `claude/thin-installer-packaging`)

Decision 0013 (`docs/decisions/0013-thin-installer.md`): research data reaches the desktop only
through the signed update list. This is the packaging half; the first-run box and the Data
Manager's part come with the app half.

- **The installer no longer carries the research databases.** `GenizahSearchPro.spec` drops
  `pgp.db`, `fjms_enrichment.db`, `visual_similarity.db`, `vs_manifest.txt`, `nli_crossref.db`,
  `fgp_transcriptions.db`, `catalog_text.db`, `shelfmark_tree.db`, `libraries_translations.db`
  and `bodleian_master_index.csv` (no reader; GS-200). It keeps `libraries.csv` (the catalogue and
  the marker every service's lookup of a bundled copy walks up to), `oxford_full_db.json`,
  `ie_volume_map.json`, `Help.html`, `icon.ico` and `shared/`, and imports `truststore` for the
  data downloads.
- **`scripts/check_thin_bundle.py`.** `--source` (run by the spec before it builds, replacing its
  three sidecar gates) refuses a build until two valid, non-revoked keys are pinned and
  `MIN_MANIFEST_SEQUENCE` is at least 1 and not below the newest published list, and refuses a
  research database in `datas`; `GENIZAH_DEV_THIN_BUILD=1` builds a test copy anyway, marked
  `NOT_FOR_RELEASE.txt`. `--dist` (run by `build_app.bat` after PyInstaller and by
  `CompileScriptGenizah.iss` before `[Files]`, replacing the pgp check on `dist\`, which fails a
  build without `pgp.db`) refuses a built tree holding research data or the marker, or lacking a
  core file. `--online` reads the published list as the app does and names each gap for this
  version's first run (sequence below the floor, a recommended artifact missing or not for this
  version, an index built for another analyzer or schema).
- **The gates move to where the data is published.** `scripts/build_data_manifest.py` checkpoints
  each file's WAL journal (a journal that stays non-empty refuses it), runs
  `check_shipping_sidecar.py` on `pgp.db` (withheld translations, `doc_relation`),
  `verify_catalog_text_sidecar.py --rows-from-meta`, `verify_shelfmark_tree_sidecar.py
  --leaves-from-meta` and `check_fgp_sidecar.py --version <v> --rows-from-meta` (new option)
  before it compresses. An entry's app range is now the previous list's for that artifact, or
  `--app`, which a new entry requires (it was ">= this checkout's version", which a checkout
  already bumped to the next version would have made unusable for the released app).
- **Installer.** The last page says the program downloads its search index and research data at
  first start (English and Hebrew). No `[InstallDelete]`: an upgrade leaves the copies an earlier
  installer bundled, which keep working until uninstall.
- **Uninstall offers to delete the downloaded data.** It asks, default No, in the installer's
  language, naming the size: only the files the program downloaded or built from its downloads,
  for the user running the uninstaller (`{localappdata}`): the catalogue's databases and the
  corpus with their unfinished downloads, the search index, its browse map, staged builds and
  downloaded parts, the letter-level index and the scholarly transcriptions' index. Puzzles and
  joins, My Library, lists, settings, logs, the image cache and the update list's rollback floor
  stay. A silent uninstall deletes nothing. `tests/test_thin_bundle.py` compares the list with the
  data catalogue and the index layout.
- **Release checklist.** `.claude/skills/release/SKILL.md` and `docs/desktop-smoke-checklist.md`
  section 11: the keys and floor, `--online`, `--dist`, the end-to-end test on a `data-test`
  prerelease from a clean Windows machine before the real release, the upgrade and the uninstall.
- Not verified here: PyInstaller and Inno Setup were not run (no Windows); see the checklist.
