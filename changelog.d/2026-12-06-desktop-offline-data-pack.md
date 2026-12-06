## [Unreleased] -- The offline data pack: research data for computers that never go online (desktop, branch `claude/thin-installer-offline-pack`)

Part (b) of the installer without research data (decision 0013). A computer that cannot reach
GitHub gets the same signed update list and parts in zip files, checked exactly as a download is.

- **The pack** (`scripts/build_offline_pack.py`, `shared/offline_pack.py`): for one published list,
  store-only zips of at most 2,000 MiB, `GenizahSearch-data-<seq>-<set>[-<k>of<n>].zip`, one set
  each for the search index, the recommended databases, the optional ones (visual similarity) and
  the corpus. Each file holds the signed envelope byte for byte, whole parts under their release
  asset names and a `README.txt` in English and Hebrew (how to install, the set's files and the
  parts each holds, the CC BY attribution the list carries). Members are sorted with one fixed
  timestamp: two builds of one list are byte-identical. The builder refuses a list the checkout's
  pinned keys do not verify, and a part missing or of another size or SHA-256 (a part carried over
  from an earlier list is named with the `gh release download` command that fetches it); it packs
  first-fit decreasing, then opens every file with the importer's own functions and requires every
  artifact of a set complete. `--measure` prints each set's size from the list alone.
- **Publishing:** `publish_data_release.py --offline <out>` uploads to the prerelease
  `offline-<seq>` once the list is live, with the data assets' rule (the same content skipped,
  other content refused); `--prune` keeps the newest two. `verify_data_release.py --offline`
  checks the release, each set's `k of n` files and, with the folder, every size and SHA-256.
  `check_thin_bundle.py --online` now also refuses a release whose list has no offline pack with
  every file of its index and databases sets.
- **Install from file...** in the Data Manager and the first-run box (`desktop/offline_pack.py`):
  pick the pack files (or a `data-manifest-*.signed.json` whose folder holds the release's
  assets). They are read in a thread; the envelope goes through `data_manifest.accept_envelope`,
  the verification half of `read_manifest` factored out so the network and the pack share it
  (keys, revocations, sequence; the floor is checked then and written only on Install). Every
  artifact the list names reads complete (ticked; a repair unticked), incomplete (part N is in
  another file, named from the README), not for this version, installed version is newer, or not
  in these files. Install runs the download's own `DataUpdateRun` and `IndexDownload` with a `get`
  that reads the pack, so every size, SHA-256, decompression, quick_check, reader and index check
  is the download's; index parts are copied through `fetch_part`, which hashes them. A zip read
  error reads "The file could not be read: ..." rather than a network sentence; the words say
  "Installing ... from the file". One item's failure does not stop the others. Members are opened
  only by names from the verified list.
- **Computers that never go online (option A):** `CompileScriptGenizah.iss` copies any
  `GenizahSearch-data-*.zip` found in the folder Setup runs from into `{app}\data-packs\`
  (`external skipifsourcedoesntexist`), and the uninstaller removes that folder. At the first
  start with data missing, those files are installed without a click and without the network,
  through the same check, with progress and then the restart question; a pack that does not
  verify is named and the first-run box follows for whatever is still missing. After a fully
  successful install the copied files are deleted where Windows allows it (a standard user usually
  cannot in Program Files: they then stay until uninstall).
- The first-run box shows **Install from file...** from the start (an offline computer need not
  wait for the list read to give up) and, when the list cannot be used, where the offline pack is.
- Hebrew for every new string (`shared/genizah_translations.py`); a native read is still wanted.
- Not verified here: Inno Setup's `external` copy and `[UninstallDelete]` (no Windows), and real
  2,000 MiB zips streamed from a USB drive; see `docs/desktop-smoke-checklist.md` section 11.
