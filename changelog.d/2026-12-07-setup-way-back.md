## [Unreleased] -- A way back to the first-run window, a tidier Settings data section, no Zenodo tick in Setup (desktop, branch `claude/setup-way-back-1796630376`)

From the second clean-machine test of the installer without research data, built to mockups the
owner approved.

- **The first-run window stays open** until a file is chosen ("Install from file...") or the build
  has started ("Build from Transcriptions.txt"): a cancelled file picker or a No at "Start
  indexing?" leaves it as it was. Before, it had closed already.
- **The bar under the tabs, with no index**, says only "There is no search index on this computer
  yet, so searching is off." and has a "Set up the research data..." button that opens the
  first-run window again (`desktop/index_download.py::mark_no_index`, `IndexRebuildBar.set_action`,
  `desktop/first_run_data.py::reopen_setup`).
- **Settings → Data and Indexes**: Research data (the index, the databases together, the optional
  ones, and Manage data...) and the image cache on Data; the indexes built on this computer, each
  with a line on what it is for and "Build / Rebuild", on Indexes. The row per database and the "Download
  Transcriptions (Zenodo)" button are gone: the Data Manager does both, checked.
- **Setup's last page** no longer offers to open Zenodo in a browser.
