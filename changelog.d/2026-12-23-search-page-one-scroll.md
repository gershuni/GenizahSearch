## [Unreleased] -- The search page scrolls as one page; example searches before a search (web, branch `claude/search-page-one-scroll`)

### Changed
- **One scroll.** The results had a scroll box of their own under the form, so a window of
  ordinary height showed two scrollbars and only a few results. The page now scrolls as one, at
  every width: the form scrolls away, and the results bar (the count, the filters, Search within)
  with the page numbers stays under the header (`web/pages/search.py` `results-sticky`,
  `web/static/common.css`). On a phone, where room is shortest, the bar scrolls with the list,
  as before. The page numbers over the list moved into that bar; a change of page brings the
  list's first result back under it; Space pages by what shows under it.
- The form no longer folds itself while the list scrolls (it folded as the results box scrolled;
  with one scroll that made the page jump under the reader). Escape and its own button still fold
  it, and a phone still folds it when a search starts.
- Tidier: less space above and inside the form, and no empty progress row kept while no search
  runs. At 1280 x 720 (Hebrew) the first result starts 347px from the top instead of 489px. From 1024px the
  results bar's corner icons keep the end of its first line, so the bar takes two lines where it
  took three (1100px, English).

### Added
- **Example searches before a search.** The results area says what to type in the mode chosen and
  offers four example searches of that mode, a click away (the search box's own examples,
  `shared/search_mode_examples.py::mode_examples`); they change with the mode. Under them: Tabular
  Search, Search the catalogue (where it is served) and Pick from the shelf
  (`web/pages/search_empty_state.py::render_idle_state`). New Search shows the same. No empty
  results bar before the first search. An example taken is counted (PostHog `search_suggestion`,
  `kind=example`).
