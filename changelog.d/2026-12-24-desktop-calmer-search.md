## [Unreleased] -- Desktop: a calmer Search tab, with a page before the first search (desktop, branch `claude/search-rows`)

### Changed

- **The controls are on one card** (`desktop/search_bars.py`, new): what is searched, the mode, where, Search
  and New Search on the first line; how it is read and what is left in or out on the second. A line of its
  own shows only in a mode that has one. The mode list and Search keep their place in every mode. Every
  control is in sight and says what it is; a narrow line wraps whole groups.
- **What is on stands as chips** (`desktop/search_chips.py`, new) under the search box: a search within
  results, the filters of Focus Search, the shelfmarks left out, one for each source. A press takes one
  away. The row wraps, where many filters needed a wider window.
- **What works on the results is on the line above them**: the count, the filters, "Matched in", Search within
  the results, Add to list, and the four exports, which were on a row under the table. That row is gone.
- **Passing messages are in the status bar.** Several were written over the count of the results.

### Added

- **Before a search** (`desktop/search_idle.py`, new), in the table's place: what to type in the mode chosen,
  the last searches, examples that run on a click, Tabular Search, the catalogue and the shelf. Recent
  searches may be private: an x hides them for now or for good, and a setting brings them back.
- **Nothing found**: the same words in another mode or place, one click each. Where the filters or the
  shelfmarks left out hide every result, a button takes those away.
- **What the search did by itself** (`desktop/search_hints.py`, new), as on the website: a shelfmark typed as words
  is searched as one, with "Search as text instead"; a system number opens its manuscript; after a short
  search, how many shelfmarks' catalogue records mention the words; the near spellings searched too.

### Fixed

- The notice of Browse's edition, the letter-level index's download and a cancelled index build wrote over the
  count of the results, or were not shown.
- "Type words or a phrase to search the transcriptions" had an unusual word for transcriptions in Hebrew.

Help's Search and Settings sections and the architecture page say so. Tests: `tests/test_desktop_search_idle_qt.py`,
`tests/test_desktop_search_hints_qt.py`, `tests/test_desktop_search_chips_qt.py`,
`tests/test_desktop_mode_list_place_qt.py`, `tests/test_text_fits_its_room_qt.py`.
