## [Unreleased] -- Scholarly texts: a joined text found only on the fragment that holds the match; a match crossing into the next page no longer hides that page's own (web + desktop, branch `ccr-8c763ede-e5on75`)

Deploy: the code, then the editions index on the server (`scripts/deploy_editions_index.ps1`,
builder 6). Either order is safe: until the new index is in place the website finds joined texts
as before, and an index built by builder 6 is read correctly by the code before this change. The
desktop gets these changes with its next installer and then builds its own index again, in the
background (the builder version is one of the inputs it compares).

### Fixed
- **A joined text was a hit on a fragment that does not hold the match (GS-323).** A PGP text on
  several fragments is indexed once per fragment, each copy holding the whole text, and only the
  fragment whose IIIF manifest holds a section's canvas had that section placed; every other copy
  still answered for it, with its page not identified. PGP 30838 has one section, on T-S 12.821
  canvas 2, and also links ENA 3682.5: a search for that section's words with a JTS library filter
  returned ENA 3682.5 alone, and without the filter named ENA 3682.5 under T-S 12.821.
  - The editions index (builder 6, `shared/editions_indexer.py`) now marks, in each fragment's copy
    of a joined text, the parts its canvases put on another fragment (`elsewhere`: that fragment's
    `sys_id`). A canvas is a fragment's when it is `<the fragment's own manifest>/canvas/<id>`,
    a number or an identifier (Princeton's canvases); PGP's own canvases, other libraries',
    nested forms and a manifest two fragments share decide nothing (`_canvas_owner`).
  - The search (`SearchEngine._edition_members`) skips an occurrence that starts in such a part:
    that fragment's own copy answers it, on its page when it is known. A library filter or search
    within then judges the fragment that holds the match, and the result no longer names the other
    fragment under "also in". The member's own text (the exclusion step's, the API's excerpt)
    leaves the other fragment's part out (`editions_search.key_text`).
  - Text that no section places stays unlocated in every copy, as before: nothing says which
    fragment holds it.
- **In the editions leg, a match crossing into the next page could hide that page's own match
  (GS-324).** After settling a page, the scan resumed at the match's end, so a match starting on
  the next page inside that span was never found (text `שלום שלום שלום`, page 1 `[0,5)`,
  page 2 `[5,14)`, query `שלום שלום`). It now resumes at the next unsettled page's start, even
  inside the match; an all-star query, which counts every occurrence, resumes at the next page's
  start after a crossing match.
- Tests: `tests/test_editions_indexer.py` (the `elsewhere` marks, the canvas forms that decide a
  fragment and those that do not), `tests/test_editions_search.py` (both defects, each failing
  before the change).
