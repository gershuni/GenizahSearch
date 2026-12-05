## [Unreleased] -- Fragment Puzzle: a saved fragment's image is found again after NLI renumbered its image ids (web + desktop, branch `claude/gs318-puzzle-image-ids`)

Deploy: code only. The desktop gets it with its next installer.

### Fixed
- **Saved and published puzzles held NLI image ids from before NLI renumbered them (GS-318).**
  A fragment keeps the NLI image id it was added with (saved joins, published copies, a web tab's
  canvas). An id saved before the renumbering names no image now, so the canvas, an export, a
  published picture and the Reading Desk's puzzle pane got nothing for that fragment, unless its
  image was already in the image cache. Ids added through Browse's or Search's *Add to Puzzle*
  before 2026-11-28 were the search index's locators, so recent puzzles could hold them too.
  - A fragment whose image is not in the cache is now given the id NLI has at its place in the
    manuscript, when that place can be told for certain (`shared/puzzle_image_ids.py`); every
    doubt keeps the old id, since a wrong image is worse than none:
    - an id the search index has as a page's locator names that page in its volume (kept when
      the page's volume cannot be told);
    - any other id, only in a manuscript of one volume. NLI decides that: the manuscript has no
      second volume (NLI answers *not found* for it) and the volume map names none. A map that
      cannot be read, a manuscript it lacks, or NLI not answering keeps the id. Then by NLI's own
      canvas label (the desktop's labels), else by the web Puzzle's `<leaf>r` / `<leaf>v` label, unless NLI's label at that
      image says the other side or NLI has that label on another canvas, else by its page index;
    - an id NLI still has, a list NLI does not give in time, or another library's fragment is
      left as it was.
  - NLI's lists are asked of NLI itself (`fetch_nli_volume_canvases`, under the NLI circuit
    breaker), never a stored copy that may hold the old ids: each once per opening, four at a
    time, for no more than 8 seconds in all. The desktop's image loaders of one opened join share
    one lookup. Opening a puzzle asks NLI nothing once its images are in the cache (the shared
    cache, or the visitor's own uploaded copies).
  - Where: opening a saved or published join and restoring a tab's canvas on the web (a visitor's
    own join is then saved with the ids now, once its images are in), the web export route, the
    desktop Puzzle's image loader (the id is kept once the image is in, and the save after the
    load writes it), and the Reading Desk's puzzle pictures.
  - On the web, an opening that is still waiting for NLI, or for the browser to clear the canvas,
    gives way to a join opened after it, or to New Puzzle: the canvas is never drawn from the earlier
    one. A join opened from the address that gave way does not bring the tab's canvas back either.
  - A fragment's folio label is not corrected: one added by an old `?add=<sys_id>,<FL id>` link
    was labelled `1r` whatever its page. Its image is found through the index, but its label
    stays, because the canvas keys fragments by it.
- Tests: `tests/test_puzzle_image_ids.py` (the rules, NLI's list, the export route),
  `tests/test_puzzle_image_ids_qt.py` (the desktop loader, opening a saved join, the Reading
  Desk), `tests/render_smoke/test_puzzle_image_ids_render_smoke.py` (the web page's two load
  paths, and an opening that gives way, while it waits for NLI or for the canvas to clear). `tests/conftest.py` keeps every test from asking NLI for
  a list unless it says so.
