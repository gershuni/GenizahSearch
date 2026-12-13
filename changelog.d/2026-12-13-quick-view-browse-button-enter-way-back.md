## [Unreleased] -- Quick View's Browse is a labelled button and Enter; back to Quick View from Browse's results bar (web, branch `claude/qv-browse-results-bar`)

### Changed
- **Quick View's Browse is a labelled button** ("Browse", its icon alone on a phone) in the header
  and in full screen, in place of a small icon among the others (`web/pages/search_results.py`).

### Added
- **Enter opens Browse from Quick View**, at the page on screen with the results bar. A button, a
  link or a text field with the focus keeps its own Enter; Quick View's own buttons (Next,
  Previous, the pages, full screen) do not, so Enter after moving with the mouse still opens
  Browse. On the keyboard-shortcuts card ("?").
- **Back to Quick View from Browse's results bar**: under "Back to the search results" in the
  bar's list, "Back to Quick View" goes back to the search with Quick View open on the result
  Browse shows. The search page opens it once its list holds that result -- the result itself,
  by its page (`?qv=<place>:<sys_id>:<page>`), so a list restored unfiltered first, or come back
  in another order, finds it; the manuscript's first result only when the search has ended
  without it -- and then drops `qv` from its address. It opens nothing when the reader opened
  Quick View or started another search meanwhile
  (`web/components/results_trail.py::quick_view_value`,
  `web/pages/search_results.py::reopen_quick_view`). Only for a search's list: Parallels Search
  has no Quick View.
