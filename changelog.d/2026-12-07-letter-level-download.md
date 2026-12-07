## [Unreleased] -- The letter-level index as a download (desktop, branch `claude/letter-level-download-1796652388`)

From the owner's approved design for the letter-level index (2026-12-07): a download like the
search index, with the local build kept. Its first-run row and the missing-index question follow in
the next PR.

- **Packaging** (`shared/passage_package.py`, `scripts/build_passage_package.py`, for the
  publisher): the index built in the app is packed as a zstd tar split under GitHub's limit,
  refused unless it opens, has this version's layout and was built from the `Transcriptions.txt`
  given. The list entry `letter-level-index` carries its manifest's SHA-256, layout, counts,
  sources and the MiDRASH CC BY credit; the parts go to the search index's `index-<version>`
  release. With `--previous` the script writes the next list, so one list can carry both indexes.
- **Download** (`desktop/passage_download.py`): the parts are fetched, resumed and hashed as the
  search index's are, unpacked into `passage_index.download` (only the names a package holds) and
  checked file by file, then put in place by the letter-level lifecycle
  (`desktop/passage_lifecycle.py::run_install_and_swap`): its lock, the window's release seam
  (once no letter-level search reads the index: while one does, it waits and tries again), the
  two-phase swap and its rollback, as a local build is. Letter-level search uses it at once. A build and a download never overlap; closing the
  app cancels the download and waits for it.
- **Data Manager**: a Letter-level index row (downloaded or built here, version, size) with
  Download / Update / Repair, Build from Transcriptions.txt, its progress and Cancel download.
  A list entry made with another layout is not offered.
- **Offline data pack**: a `letter-level` set; installing it from a folder or zip file needs no
  restart.
- The list's update check (`shared/data_manifest.py::parse_offer`) knows the new kind; older apps
  skip the entry.
