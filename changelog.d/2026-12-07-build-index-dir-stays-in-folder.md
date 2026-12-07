## [Unreleased] -- An index build into a new folder no longer moves the app's index folder (web + desktop, branch `claude/exciting-mayer-ycc5lf`)

- **`build_index.py --index-dir <folder>` no longer makes `<repo>/Genizah_Index`, and its log goes
  into `<folder>`.** The script made `Genizah_Index` next to the code before importing anything,
  whatever its arguments, and the loggers opened `genizah.log` and `lab/lab_genizah.log` in it at
  import, before `--index-dir` was read. On a machine running the app from source with its index in
  `~/Genizah_Tantivy_Index`, one such build left that folder holding only the two logs, and
  `shared/config.py` then preferred it: the app and every script run from the repository opened an
  empty index folder, and read settings, lists and My Library from it. On the server the same build
  wrote its logs into the live `Genizah_Index`. Now the arguments are read before the import, and
  `--index-dir` sets `GENIZAH_INDEX_DIR`, a new override that `shared/config.py` takes ahead of the
  portable, legacy and AppData folders (`docs/guides/ENV_VARS.md`): the build's logs go into
  `<folder>`, and nothing is made or written in `<repo>/Genizah_Index` or in the live index folder.
  A folder named that way that cannot be made stops the run; it is never swapped for the portable
  one. Without `--index-dir` nothing changes: the script still makes `<repo>/Genizah_Index` and
  builds there, as the server expects, and `--caches-from` copies the caches as before. Importing
  `build_index.py` no longer makes the folder either. The index built is the same (a small build
  with the old and the new script gave the same documents and browse map).
  `tests/test_build_index_dir.py` runs the script in a temporary repository root.
