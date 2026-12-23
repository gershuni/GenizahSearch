## [Unreleased] -- A search run again from an offer no longer hangs on an error (web, branch `claude/search-offer-rerun-hang`)

### Fixed

- **A search run again from an offer on the search page now ends as any search does when it
  comes back with an error** (Fuzzy, Variants, Advanced or the catalogue after a search that found
  nothing, another choice of transcriptions, "Did you mean", "Search as text instead"): its
  message is shown, Search returns, and the next search runs. Before, the offer was gone by the
  time a time limit or a refused query came back, the message could not be shown, and the page
  stayed "running" and refused every new search until it was reloaded. Each offer now runs its
  search from the search box's place on the page
  (`web/pages/search_input_notice.py::InputNotice._box_slot`).
