## [Unreleased] -- Small faults on the website's pages (web, branch `claude/web-small-faults`)

### Fixed
- **Reading Desk: a long edition's name stays in its column.** The version chooser on a fragment's row
  was as wide as its name and ran up to 240 px past the column. It now takes the room the row leaves, on
  one line where there is room, and the name is cut at its end, on a Hebrew page too
  (`web/pages/browse_toolbars.py`).
- **Text that faded in the dark theme**: Recto and Verso and the move and remove buttons on the Reading
  Desk, the headings on What's New. A library code's chip in Browse's "Select Manuscript" window, the
  shelfmark picker and the Joins Lab had no readable text in some themes: it has the theme's own ground
  now (`gs-chip-primary`).
- **Browse by Identification says it is loading**: its sign stays from the page's opening until the list
  is drawn, and the list no longer waits for the authors' and works' names. `?lang=he` in its address is
  no longer reported as a part that was not understood, and the reader's last filters come back with it.
- **Community**: a Hebrew title that opens with a shelfmark keeps its quotation marks and colon in place
  on the English page; a join's badge reads "Join", not "Join (noun)"; an item opens by "Details" with one
  arrow, where there were two and no word.
- **Joins Lab** with no fragment pinned: the start block is in the middle of the page.
- Recently Viewed on Browse no longer writes a shelfmark twice for a manuscript with no catalogue title.
- "Login Required" on My Profile and My Edits is centred over its button; Browse by Identification's title
  is centred in Hebrew, as in English; "Select Manuscript" has its close button on the heading's line.

### Tests
- `tests/test_web_page_details.py`, with additions to the Browse start page, Reading Desk and Browse by
  Identification tests. `tests/test_search_api.py` and `tests/test_web_variant_settings_per_visitor.py` no
  longer depend on whether this machine has the catalogue database: with it, the public API answers a
  repeated search from the result it kept, and the tests' second search was never run.
- `tests/test_browse_image_first_draw.py` waits for the page's second drawing instead of one second, which a
  busy machine passed.
