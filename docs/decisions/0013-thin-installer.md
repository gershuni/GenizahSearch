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
the update check download it into `%LOCALAPPDATA%\GenizahSearchPro\data\` and the index folder,
or an offline data pack carries that same list and its parts to a computer that cannot reach GitHub.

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
- **An offline data pack is the list and its parts in zip files, installed as a download is.**
  `scripts/build_offline_pack.py` writes, for one published list, store-only zips of at most
  2,000 MiB (`GenizahSearch-data-<seq>-<set>[-<k>of<n>].zip`; the sets: the index, the recommended
  databases, the optional ones, the corpus), each holding the signed envelope byte for byte, whole
  parts under their release asset names and a `README.txt` (English and Hebrew; the set's files;
  the CC BY attribution: the full citation and the licence with its link, as the list entry gives
  it; the same credit is written as `ATTRIBUTION.txt` beside the installed transcriptions and in
  every data release's notes). Two builds of one list are byte-identical. They are published as the
  prerelease `offline-<seq>` (`publish_data_release.py --offline`, the newest two kept), and
  `check_thin_bundle.py --online` refuses a release whose list has no such pack.
  The import (`shared/offline_pack.py`, `desktop/offline_pack.py`) trusts nothing in the files
  but the signed list: the envelope goes through `data_manifest.accept_envelope`, the network
  path's own function (keys, revocations, sequence; the floor checked when the files are read and
  written only on Install, so a pack older than the floor is refused); the parts go through the
  download's own runs with a `get` that reads the pack, so every size, SHA-256, decompression,
  database and index check is the download's; members are opened only by names from the verified
  list. "From a folder or zip file..." is in the Data Manager, and "No internet on this computer?" in
  the first-run box: the folder the pack files were saved in, a zip of it (unpacked beside the data
  first, then removed), or the files themselves; each artifact the list
  names reads complete, incomplete, not for this version, installed version is newer, or not in
  these files, and only complete ones install.
- **A computer that never goes online: pack files beside Setup.** One installer for everyone.
  `CompileScriptGenizah.iss` copies any `GenizahSearch-data-*.zip` in the folder Setup runs from
  into `{app}\data-packs\` (`external skipifsourcedoesntexist`: none there is not an error), and
  the uninstaller removes that folder. At the first start with data missing, the program installs
  what those files hold without a click and without the network, through the same check; a pack
  that does not verify is named and the first-run box follows for whatever is still missing.
  After a fully successful install the copied files are deleted: Setup makes that one folder
  writable for users (`[Dirs]`, `Permissions: users-modify`), which is safe because nothing there
  is installed unless the signed list names and verifies it.
- **The letter-level index is a download too** (2026-12-07). It is published in the signed
  list as `letter-level-index` (packaged by `scripts/build_passage_package.py` from an index
  built from the same `Transcriptions.txt` as the published search index, its parts in the same
  `index-<version>` release) and offered in the Data Manager and as its own offline pack set
  (`letter-level`). A download is put in place through the letter-level lifecycle's own swap
  (`desktop/passage_lifecycle.py::run_install_and_swap`), so a failure leaves the index the user
  had. Building it on the computer stays the other way. The first-run window offers it ticked,
  beside the search index, and builds it here when it is left out (after the search index's build,
  one build at a time). When it is missing and letter-level search is picked, or at startup, one
  question offers Download, Build here instead or Later (`desktop/passage_offer.py`), where the
  app used to fall back to chunk search without a word.
- **Uninstall asks before it deletes downloaded data.** The uninstaller asks, default No and in
  the installer's language, whether to delete the data the program downloaded or built from its
  downloads, with its size, for the user running the uninstaller only (`{localappdata}`), and
  only when that is the signed-in user: when a standard user types an administrator's password,
  Windows runs the uninstaller as the administrator, so it asks nothing and keeps everything. It
  deletes only the listed files and folders: the catalogue's databases and the corpus with their
  unfinished downloads, the search index with its browse map, staged builds and downloaded parts,
  the letter-level index and the scholarly transcriptions' index. Never the user's own data
  (puzzles and joins, My Library and its indexes, lists, settings, logs, the image cache) or the
  update list's rollback floor (`data_manager_state.json`). With the data moved to another drive, that drive's
  entries are added only after the identity check of [decision 0014](0014-data-location.md).
- **The first start speaks Setup's language.** Setup leaves its language in `{app}\setup.ini`;
  with no choice saved yet, the program's first start takes it (else the Windows display
  language) and saves it (`shared/first_language.py`). A program that ran before in that Windows
  profile (its `config.pkl` is there) keeps English, the old default, so an update's silent Setup
  never switches a returning user.

## Why

The installer was several hundred MB, most of it data that changes on its own schedule. A
database fixed between releases reached users only with the next app release, and an install
carried every database whether or not its features were used. With a signed list the data can be
updated alone and chosen per user. But a thin installer without a working list leaves its users
with nothing to search, so the build itself refuses until the keys and a floor are pinned, and
the release checklist requires the published list to serve the new version's first run
(`check_thin_bundle.py --online`).

## Consequences

- A computer with no internet access gets the data from an offline data pack: copied beside
  Setup (installed at the first start) or chosen in the Data Manager or the first-run window (the
  button was "Install from file..." when this was decided). The packs carry the
  index, so such a user no longer builds it from `Transcriptions.txt`. A pack is built and
  published for every list generation, because an app refuses a pack older than its floor.
- The offline data pack doubles the disk the data takes while its copied files stay in the
  program folder.
- `MIN_MANIFEST_SEQUENCE` and `tests/fixtures/data_manifest_latest.json` are raised at every
  release (decision 0012); `--source` refuses a floor below the fixture.
- A publishing mistake (a missing entry, an `app` range that excludes the new version, an index
  built for another analyzer) now leaves a fresh install empty, which is why `--online` runs
  before the release and names each gap.
- `check_shipping_sidecar.py` keeps guarding the web deploy of `pgp.db` (its deploy script is
  kept in the private repository).

## Supersedes

The installer carrying the databases (the spec's `datas` and its three sidecar gates; the pgp
check on `dist\` in `build_app.bat` and the installer script).

## Enforced by

[tests/test_thin_bundle.py](../../tests/test_thin_bundle.py) (the spec, `build_app.bat`, the
installer script and its uninstall list, `check_thin_bundle.py`),
[tests/test_data_scripts_run.py](../../tests/test_data_scripts_run.py) (the publishing gates and
`--app`), [tests/test_shipping_sidecar_guard.py](../../tests/test_shipping_sidecar_guard.py),
[tests/test_offline_pack.py](../../tests/test_offline_pack.py) (the import, its refusals, the
first start with pack files beside the program) and
[tests/test_build_offline_pack.py](../../tests/test_build_offline_pack.py) (the builder,
publishing and its check).
