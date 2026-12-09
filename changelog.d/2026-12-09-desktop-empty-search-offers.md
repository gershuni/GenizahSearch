## [Unreleased] -- Desktop: the offers after an empty search, and an English query searched as typed (desktop, branch `claude/desktop-empty-search-offers`)

- **After a text search that finds nothing, the Search tab offers the same query again**, on the
  line inside the empty results box, under "Did you mean <Hebrew>?" when it is shown: Fuzzy,
  Variants, Advanced with `#` before the first word (for Hebrew words), the catalogue with its
  count, and "Search as a passage in Parallels Search" for a pasted passage of 40 letters or
  more where letter-level parallels are loaded. The order is the website's
  (`shared/empty_search_offers.py::offer_order`): a query with a Latin, Greek or Arabic letter
  gets the catalogue first. The catalogue's link shows once counted and only when the catalogue
  holds the words; it is now counted whether or not "Did you mean" is shown.
- A re-run sets the mode through one helper (`desktop/empty_search_offers.py::set_target`) and
  runs the search's own query with every other control as it is. The Parallels link fills the
  Parallels Search text and chooses letter-level search; it runs nothing.
- **An English query is searched as typed**, as on the website: the question "the catalogue
  records or the translations?" is gone (`desktop/search_sources.py::route_english_query` and
  its helpers, and `shared/search_box_input.py::asks_where_to_search_english` and
  `is_latin_script_query`, which nothing calls any more). When it finds nothing, the catalogue
  is offered first.
- Help (`Help.html`, both languages) says what an empty search offers and how an English query
  is searched.
- Code: `desktop/empty_search_offers.py` (new); the catalogue count moved there from
  `GenizahGUI`; `rerun_box_text` moved to `shared/empty_search_offers.py`. Tests:
  `tests/test_desktop_empty_search_offers.py` (new), `tests/test_desktop_layout_suggestion.py`.
