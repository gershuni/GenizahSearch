# 0013 -- The desktop installer carries the program, not the research data

- **Status:** binding
- **Date:** 2026-12-06
- **Source:** the desktop thin installer, stage 4 (the installer stops carrying the databases),
  following [decision 0012](0012-signed-data-manifest.md).

## Decision

The desktop installer carries the program and its core files: `libraries.csv` (the catalogue,
and the marker every service's lookup of a bundled copy walks up to), `oxford_full_db.json`,
`ie_volume_map.json`, `Help.html`, `icon.ico` and the `shared` code. The research databases
(everything `shared/data_catalog.py::SPECS` lists), `vs_manifest.txt` and
`bodleian_master_index.csv` are not in it, and the search index never was. Research data reaches
a user only through the signed update list (decision 0012): the first run, the Data Manager and
the update check download it into `%LOCALAPPDATA%\GenizahSearchPro\data\` and the index folder.

- **A build is refused until its users could get the data.** `GenizahSearchPro.spec` runs
  `scripts/check_thin_bundle.py --source` before it builds: two valid, non-revoked keys pinned; a
  `MIN_MANIFEST_SEQUENCE` of at least 1, not below the newest published list; no research database
  in `datas`. So the release that pins the keys is the first thin one, and its download path is
  tried end to end on a `data-test` prerelease from a clean Windows machine before it ships.
  `GENIZAH_DEV_THIN_BUILD=1` builds anyway, for testing the screens of an install without data;
  that build carries `NOT_FOR_RELEASE.txt`.
- **A built tree is checked before it is packaged.** `build_app.bat` after PyInstaller and
  `CompileScriptGenizah.iss` before `[Files]` run `check_thin_bundle.py --dist`: the core files
  present; no research database, `vs_manifest.txt` or `NOT_FOR_RELEASE.txt` anywhere in it.
- **The gates move to where the data is published.** `scripts/build_data_manifest.py` checkpoints
  each file's WAL journal (a journal that stays non-empty refuses it) and runs the checks the
  installer build ran: `scripts/check_shipping_sidecar.py` on `pgp.db` (no withheld translations,
  `documents.doc_relation` present), the catalogue and shelf tree verifiers, the FGP check at the
  version published. An entry's app range is the previous list's, or `--app` (required for a new
  entry), never "this checkout's version or later".
- **An upgrade never hurts an older install.** The installer has no `[InstallDelete]`: copies an
  earlier installer bundled stay in the program folder, are still read (after a downloaded copy),
  and go when the program is uninstalled.
- **Uninstall asks before it deletes downloaded data.** The uninstaller asks, default No and in
  the installer's language, whether to delete the data the program downloaded or built from its
  downloads, with its size, for the user running the uninstaller only (`{localappdata}`). It
  deletes only the listed files and folders: the catalogue's databases and the corpus with their
  unfinished downloads, the search index with its browse map, staged builds and downloaded parts,
  the letter-level index and the scholarly transcriptions' index. Never the user's own data
  (puzzles and joins, My Library and its indexes, lists, settings, logs, the image cache) or the
  update list's rollback floor (`data_manager_state.json`).

## Why

The installer was several hundred MB, most of it data that changes on its own schedule. A
database fixed between releases reached users only with the next app release, and an install
carried every database whether or not its features were used. With a signed list the data can be
updated alone and chosen per user. But a thin installer without a working list leaves its users
with nothing to search, so the build itself refuses until the keys and a floor are pinned, and
the release checklist requires the published list to serve the new version's first run
(`check_thin_bundle.py --online`).

## Consequences

- A computer with no internet access needs the data some other way (an offline pack, or a
  second installer that carries it); until one is chosen, such a user builds the index from
  `Transcriptions.txt` and has no databases.
- `MIN_MANIFEST_SEQUENCE` and `tests/fixtures/data_manifest_latest.json` are raised at every
  release (decision 0012); `--source` refuses a floor below the fixture.
- A publishing mistake (a missing entry, an `app` range that excludes the new version, an index
  built for another analyzer) now leaves a fresh install empty, which is why `--online` runs
  before the release and names each gap.
- `check_shipping_sidecar.py` keeps guarding the web deploy (`scripts/deploy_pgp_sidecar.ps1`).

## Supersedes

The installer carrying the databases (the spec's `datas` and its three sidecar gates; the pgp
check on `dist\` in `build_app.bat` and the installer script).

## Enforced by

[tests/test_thin_bundle.py](../../tests/test_thin_bundle.py) (the spec, `build_app.bat`, the
installer script and its uninstall list, `check_thin_bundle.py`),
[tests/test_data_scripts_run.py](../../tests/test_data_scripts_run.py) (the publishing gates and
`--app`), [tests/test_shipping_sidecar_guard.py](../../tests/test_shipping_sidecar_guard.py).
