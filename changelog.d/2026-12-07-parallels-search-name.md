## [Unreleased] -- Desktop: Composition Search is now Parallels Search, and its run button reads Search (desktop, branch `claude/magical-pasteur-dje9r0`)

- **The tab takes the website's name.** "Composition Search" puzzled users, and the Hebrew
  already used two names inside the same tab (חיפוש חיבורים on the tab, חיפוש מקבילות on its
  help button and history menu); the Browse tab's 🔍 Parallels button opened a tab with a
  different name. The tab, the side menu, the keyboard-shortcuts window, three startup tips,
  the Settings text-size hint, the export file name and report heading, and Help (English and
  Hebrew) now say Parallels Search / חיפוש מקבילות. The section keeps its place, its icon and
  Ctrl+2; its hover in the side menu and on the tab says "Formerly Composition Search", and so
  does the first line of its Help section. Kept as they were: the "Same composition" relation
  label (the scholarly sense), internal names (`composition_tab`, session and config keys, the
  `#composition` Help anchor) and the What's New entries of past releases.
- **Analyze is now Search, beside the text.** The run button read "Analyze" at start-up and
  "Analyze Composition" after every run (and lost its bold then); it now reads Search, like the
  Search tab's, and stays the same after a run (`desktop/parallels_tab.py::RUN_STYLE`). With the corpus
  choice, Pause and New it moved to the end of the "Search method" row, next to the text box,
  instead of landing wherever the wrapping options row broke.
- **"Search again with the results" moved to the results.** The green "Full Recursive Search"
  button sat beside the run button with the same weight and three names. It is now a quiet link
  under the results, beside ☆ List, shown in a chunk search once there are results; with ticked
  results it reads "Search again with the ticked results", and the same item is on a new
  right-click menu on the results (with Open). In letter-level mode the link is not shown: the
  Witnesses window's "Run auto-expand now" does that job, under its one name
  (`desktop/parallels_tab.py`, which `genizah_app.py` only wires in;
  `tests/test_parallels_search_name.py`, `tests/test_parallels_search_layout_qt.py`).
