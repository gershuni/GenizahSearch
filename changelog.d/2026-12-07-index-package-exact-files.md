## [Unreleased] -- Desktop: the search-index package holds only the files the index uses (desktop, branch `claude/index-package-exact-files-1796661820`)

- **A file left in the index folder no longer goes out with the index.** `scripts/build_index_package.py`
  packed every file under `tantivy_db/` but the two lock files, so a note, a backup or an old
  segment left there would have reached every user who downloads the index. It now packs exactly
  what the two Tantivy indexes use (the main one and `seams/`: `meta.json`, `.managed.json` and
  the files of the segments `meta.json` names) with the marker, the build record and
  `seams/seam_format.json`; any other file stops the packaging, named
  (`shared/index_package.py::stray_files`). The letter-level package already took a fixed list.
- **An installed index can be packed again.** The two files the app writes into an index it
  downloaded (`ATTRIBUTION.txt`, `index_source.json`) are left out; packed, `ATTRIBUTION.txt` was
  in the package twice and the install refused it.
