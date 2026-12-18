## [Unreleased] -- Desktop: a plain sentence when the update list cannot be read; one round "?" (desktop, branch `claude/desktop-small-faults`)

- **The first-run window and the Data Manager without a network** said "The update list could not
  be read; your installed data is unchanged." followed by the HTTP library's whole exception in
  parentheses (`HTTPSConnectionPool(host='api.github.com', ...) ... [WinError 10061] ...`). They now
  say "The update list could not be read. Check your connection and try again.", in Hebrew too; the
  exception goes to the log (`desktop/data_manager.py::read_list`) and stays in the result's
  `detail`. A list that was read and verified but could not be saved on this computer (a full
  disk, a folder that cannot be written to) says that instead, and where to look
  (`shared/data_manifest.py::STATE_NOT_SAVED`). The offline data pack window keeps its own
  wording: its failure is a local file's, not the connection's.
- **The orange "?" that opens Help is round, and made in one place.** Five copies of its style
  (Search, Parallels Search, Browse by Shelfmark, Lab Mode, the Tabular Search window), with two
  radii, beside the shared one in `desktop/help_button.py`, drew a flat 30 x 16 rectangle: Qt
  drops a corner radius larger than half the button's height. `shape_help_button` now makes every
  "?" a 24 x 24 square with a radius of 12 and no margin (Lab Mode's panel gives its children a
  5 px bottom margin), a circle. The small grey "?" beside an option
  (`desktop/option_help.py`) is unchanged.
