## [Unreleased] -- Browse from Quick View shows the results bar (web, branch `claude/qv-browse-results-bar`)

### Fixed
- **Browse opened from Quick View had no bar to the search's other results**, the one Browse
  shows when it is opened from a result card. Quick View's Browse buttons (the header's, full
  screen's and the Actions card's) now carry the bar's list and the result's place in it, as the
  card's link does, following the result on screen; a result past the list the bar was kept for
  opens Browse without it (`web/pages/search_results.py::quick_view_trail_params`).
