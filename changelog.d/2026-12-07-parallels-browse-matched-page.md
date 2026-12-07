## [Unreleased] -- A parallel opens Browse at the page that matched (web, branch `ccr-d718305e-n1x81e`)

- **Browse from a Find Parallels result opens the matching page, not page 1.** Reported by a user:
  a parallel in Ms. Evr. Antonin B 269 opened at page 1 of 17, with nothing saying which page held
  the text. Every Browse link on `/parallels` (the result's Browse button, the shelfmark in the
  group header, View manuscript) carried only `sys_id`, so Browse opened the first page of the
  first volume. They now carry the page, its volume and fragment from the result's `raw_header`,
  and the matched words as `highlight`, as the Search cards already did: both use
  `web/pages/search_results.py::page_browse_url`. The group header opens its best-scoring match.
  `tests/test_parallels_browse_page.py`.
