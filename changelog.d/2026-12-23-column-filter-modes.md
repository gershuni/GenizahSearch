## [Unreleased] -- Desktop: every column filter reads an exact phrase, all the words or any of them (desktop, branch `claude/filter-modes`)

The title filter's three choices (`2026-12-21-title-filter-modes.md`) are now in the filter of every
text column: Library, Shelfmark, Title, Snippet and Domain in the Search table; Library, Shelfmark,
Title, Context and MS Context in Parallels Search. So one filter can keep "T-S 12, ENA 2" or the
snippets that hold two words in any order.

- One rule for all of them, `shared/title_filter.py`, unchanged: terms are split on spaces, or on
  commas where the text holds one, for terms of several words, as most shelfmarks are. A filter saved
  with an earlier session has no mode and reads as the exact phrase.
- The line in the Manuscript Viewer that names the filters behind its list says the mode too.
- Four faults beside it:
  - The hint under the choices was cut in English, where it takes two lines.
  - The snippet and context filters read the hit's marks (`*word*`), so a phrase that ran over the
    edge of a hit was never found. They read the text as it shows.
  - A Library filter in the Search table did not light the column's funnel.
  - Parallels Search's Src column had a funnel whose filter nothing read; it is gone.
- The website's shelfmark and text boxes still read one phrase.
- Help says so, in both languages.
- Tests: `tests/test_title_filter.py`, `tests/test_result_view_window.py`,
  `tests/test_comp_viewer_filters.py`.
