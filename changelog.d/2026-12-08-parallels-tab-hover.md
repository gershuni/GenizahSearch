## [Unreleased] -- Desktop: Parallels Search's tab keeps its own hover, with the former name under it (desktop, branch `claude/parallels-tab-tooltip`)

- **The tab's hover names the tab and its key again.** Each tab's hover reads "<name> (Ctrl+N)";
  for Parallels Search the line "Formerly Composition Search" took the place of that hover instead
  of joining it, so the tab said only "לשעבר: חיפוש חיבורים". It now reads "חיפוש מקבילות (Ctrl+2)"
  with the former name on the line under it, as the side menu's button already did
  (`desktop/parallels_tab.py::note_former_name`).
- Tests: `tests/test_parallels_search_layout_qt.py` (the hover after the call, in the order
  `GenizahGUI.__init__` makes them; and a tab without a hover).
