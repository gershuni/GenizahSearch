## [Unreleased] -- The MiDRASH credit goes with the transcriptions wherever they are handed on (desktop, branch `claude/transcription-credit-1796644519`)

The transcriptions file is redistributed unchanged, under CC BY 4.0. Its credit now travels with
it: the full citation (never "et al."), the licence with its link, and that the file is MiDRASH's
own, unchanged (only compressed and split for the download). One text, made from the canonical
citation (`shared/export_utils.py::midrash_attribution`, `MIDRASH_CORPUS_ATTRIBUTION`):

- **The signed update list:** the transcriptions' entry carries the whole credit, so the offline
  data pack's README prints it in full (`scripts/build_data_manifest.py`; the README now prints a
  credit of several lines, indented, without repeating the link or the licence).
- **Beside the installed file:** `ATTRIBUTION.txt` in the transcriptions' folder, written when they
  are installed (downloaded or from the offline files), removed with them by the Data Manager and
  by the uninstaller (`shared/data_catalog.py::write_corpus_attribution`).
- **The release pages:** every data release's notes carry the credit; a release published before
  this gets it the next time something is published to it (`scripts/data_release_client.py`).
- **The search index's own credit** (`ATTRIBUTION.txt` in the index, and its list entry) is made
  from the same citation in full, where it held an abbreviated copy.

Takes effect with the next list and pack published (the credit in the list) and the next app
build (the file beside the transcriptions).
