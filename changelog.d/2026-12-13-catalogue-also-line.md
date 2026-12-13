## [Unreleased] -- A catalogue line above the results of a short text search (web, branch `claude/catalogue-also-line`)

An experiment. Most searches for catalogue information find something in the text, so they
never see the catalogue offer that follows an empty search. After an Exact, Variants or Fuzzy
search of 1-3 words that found rows, the notice row now adds "Also: N shelfmarks whose
catalogue records mention <query>" (Hebrew: "וגם: ..."), when the catalogue counts at least as
many shelfmarks as the results header. The link runs the same text in Catalog.

- `web/pages/search_input_notice.py::InputNotice.offer_catalogue_also`: one count with the
  visitor's switches (`limit=0`), off the loop, scheduled after the rows are drawn
  (`web/pages/search.py`, beside the empty search's offer); dropped when another search began.
- Not after a typed shelfmark, in a Search-within chain, where the catalogue isn't served or
  ready, when the results count is cut off, or when filters, exclusions, NOT words or a text
  position narrow the rows (the comparison would be wrong there).
- Counted as PostHog `search_suggestion` with a new kind, `catalogue_also` (`mode`, `words`,
  `script`, `catalogue_count`, `text_shelfmarks`; never the query), once per search when shown
  and again when taken. The threshold is a starting point, to be tuned from these counts.
- Both catalogue links on the notice (this one and the one after an empty search) now run a
  query that begins with a sign character (`?abc` of `=?abc`) in Catalog as it is, through
  `rerun_box_text` and as text, as the empty state's buttons do; before, the page read the sign.
- Tests: `tests/test_search_catalogue_also.py`.
