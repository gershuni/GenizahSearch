## [Unreleased] -- A manuscript whose shelfmark has no number is named on its website pages by its own (web, branch `claude/duplicate-pages-indexing-020353`)

A fix. Both apps show a record under the shortest of its call numbers, and for 652 records the
shortest has no number: it names a collection, not the record. 539 Manchester records were all
"Gaster, Moses Collection" (each is "Gaster Printed series <n>"), so their /browse pages had one
title, description and heading, and Google Search Console reported them as duplicates ("Duplicate,
Google chose different canonical than user").

- `shared/heading_shelfmark.py` (new, pure): such a record gets a heading, its one numbered call
  number, when it has exactly one, no other record of its library holds it (compared without
  case, spacing, a leading "Ms." or an institution written out before "Ms."), and it is plain:
  never an image file name, a printed catalogue's reference, or a form with an owner or an
  institution before the number. 563 records over the 2026-12-14 catalogue (Manchester 539, HAS
  19, Mosseri 4, NLI 1); 0.4 s more at catalogue load. A record with two numbered call numbers
  (HAS "Kaufmann GEN 36" and "GEN 446") keeps its shelfmark.
- `MetadataManager._load_csv_bank` stores it as `heading_shelfmark` (a failure leaves none). The
  shelfmark itself is unchanged, so lookup, the Shelfmark search, joins, lists, exclusions, the
  CUDL identity, the puzzle, the desktop app, results and exports are as before.
- Where a page names its record: Browse's served title, description, structured data
  (`alternateName` keeps the catalogue's) and no-script block (`web/main.py`; the heading wins over a
  `shelfmark=` in the address, as the visible heading does); the title it writes once the manuscript
  is shown, the heading, the catalogue panel's Shelfmark, Copy shelfmark, the citation, the print
  headers (one page and all pages) and the full-screen editor (`web/pages/browse.py::_record_heading`,
  `BrowsePage.shelfmark` unchanged); the reading-mode bar; and the plain record page's heading and
  title, which lists the catalogue's among the other call numbers
  (`shared/manuscript_record.py::record_from_row`).
- A shelfmark with a number is left as it is, even where several records share it (JTS "Ms.
  2852" for each "ENA 2852.<n>"): choosing among such a record's other call numbers showed
  numbers the catalogue itself contradicts, so that waits for its own review.
- Not yet: the Reading Desk's fragment labels, Add to List, Send Comment and the enrichment
  dialogs (catalogue, bibliography, measurements, visual similarity) still name such a record by
  its shelfmark (some of them store it or look it up).
- Tests: `tests/test_heading_shelfmark.py`, `tests/render_smoke/test_browse_heading_shelfmark_render_smoke.py`.
