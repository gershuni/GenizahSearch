## [Unreleased] -- Desktop: the result filters on their own line above the table, as on the website (desktop, branch `claude/desktop-search-results-line`)

- **The Search tab's second line keeps what decides the search**: Transcriptions, Gap, Tabular
  Search, Focus Search, the mode's own controls, the options of every mode and Exclude
  Shelfmarks. **The filters of the results already found move to a line of their own, right above
  the table**, after the count of the results: Domains, Measurements, Search within the results,
  the My Library filter and "Matched in" (`desktop/search_results_line.py`). The website's
  results row holds the same: the count and the result filters.
- Together they needed about 1,450 px after a search, so in any window narrower than about
  1,700 px (a 1920 px screen at 125 % gives 1,536) the last filter, "Matched in", wrapped onto a
  third line by itself. Measured in the program with Hebrew labels, the second line now needs
  about 880 px and stays one line in windows from 1,000 to 1,920 px wide; the results line too.
- **The results line shows while there is a result list**, even one whose every row a filter
  hides, so the filter can be undone; it hides with the list. Its count says "52 results", or
  "Showing 12 of 52 results" while filters hide some, from the same composer as the status line
  (`GenizahGUI._search_status_summary`). Tab goes from the end of the second line into it.
- **The variant settings (⚙) and Lab Mode end the second line, at its far end** (the left
  edge in Hebrew), apart from what is set for each search; Deep Scan, shown in Lab Mode, goes
  with them. Where the line has no room for the pair, it wraps as one to the start of the next
  line. A wrapping line can now hold one such item (`desktop/widgets/flow_layout.py::FlowLayout.add_at_end`).
  PGP Tags hides it, as it hides the options it came from. Tab goes from Exclude Shelfmarks to
  ⚙ and Lab Mode.
- **Help** places "Matched in" on the line above the results, in both languages.
- **Tests:** `tests/test_desktop_search_results_line_qt.py` (new: which line holds which
  control, the line's place above the table, shown and hidden with the results, a table's rows
  alone show it, Tab order, the count's wording).
