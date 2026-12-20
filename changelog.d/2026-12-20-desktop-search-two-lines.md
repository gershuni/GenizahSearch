## [Unreleased] -- Desktop: Search on two lines, as on the website; Browse's first row wraps (desktop, branch `claude/desktop-search-two-lines`)

- **The Search tab's first line keeps the query box, the mode list, Search, where to search, New
  and the "?".** Transcriptions, Gap, Tabular Search and Focus Search moved to the second line,
  first on it, then the options of every mode and the result filters, as on the website's two-line
  form. On the first line they left the query box a few letters wide ("לד…") in a window 1000 px
  wide with the side menu; now it has about 380 px there, and the Search tab no longer sets the
  window's least width (618 px, was 1020). The second line wraps, so nothing on it is squeezed.
  Gap, Tabular Search and Transcriptions keep their rules in each mode
  (`desktop/search_row1.py::show_mode_extras`, `desktop/search_sources.py::update_sources_visibility`);
  Focus Search hides itself in PGP Tags, as it did with the first line's other controls. The mode
  list still keeps its place and width in every mode. Tab goes from the first line's "?" to
  Transcriptions, Gap, Tabular Search and Focus Search. Transcriptions' label and list wrap as one
  (`sources_box`).
- **Browse by Shelfmark's first row wraps** instead of squeezing the System ID and Shelfmark fields
  to a few letters in a narrow window. ◀, the two fields and ▶ wrap as one, and so do FL and Go
  (`desktop/widgets/flow_layout.py::flow_group`); the "?" stays in the corner. The tab's least
  width falls from 926 to 487 px. At 1400 px the row looks as before.
- **Help** places Transcriptions and Tabular Search on the second line, under the search box, in
  both languages.
- **Tests:** `tests/test_desktop_mode_list_place_qt.py` (what line 1 holds, line 2's first four,
  the query box's room in a narrow window, Focus Search in PGP Tags),
  `tests/test_desktop_search_bar_keys.py` (Tab on both lines),
  `tests/test_desktop_browse_row_wraps_qt.py` (new: wrapping, the groups kept whole, the "?" in
  the corner, Tab order), `tests/test_desktop_editions_ui.py`.
