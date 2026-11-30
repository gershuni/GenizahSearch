## [Unreleased] -- Scholarly texts placed on a page only by evidence; the research skill's output and links (web + desktop, branch `fix/joined-texts-pages`)

### Fixed
- **Searching the editions and translations named the wrong page or fragment.** A PGP text on
  several fragments whose links each said "recto" was placed whole on page 1 of every fragment, so a
  match on one fragment was shown on another, with its page marked identified (PGP 1609: a phrase on
  T-S 10K8.13 led on T-S 6J2.15). Reviewing that fix found the same kind of claim elsewhere, and the
  editions index (builder 5) now names a page only from evidence that it holds the text:
  - a section's page comes only from a canvas at the fragment's own IIIF manifest
    (`.../canvas/N`), by the page's own number. The sidecar's canvas number is a running count
    across the edition when the canvas has no number of its own, and PGP's and other libraries'
    canvases do not number the fragment's images;
  - a joined text is placed section by section on the fragment that holds each, never whole by its
    side;
  - a one-fragment text follows its sections' canvases before its link's side (PGP 8043's verso
    address was on page 1), and a whole-text rule yields to a text that heads more than one page
    (heading lines Recto and Verso, ע"א and ע"ב, צד א and צד ב, 1r and 1v, 1a and 1b, r and v,
    or a second side headed after text:
    FGP 4332, 15546), sections on two canvases, or a canvas on another page (T-S 32.7). Section
    labels and headings place nothing themselves: they are the document's own (its recto may be
    on the fragment's verso);
  - the one-page rule holds only where the NLI image list has no more images than the index has
    pages (FGP 4332's verso is listed, not indexed);
  - a section is found by its words, spacing folded (the sidecar's sections drop no-break spaces
    the text keeps), only where they occur once and no other section overlaps them, and is not
    placed when it heads more than one page (PGP 4863);
  - an FGP whole-document row's sections are the pages of a PDF, not images, and name no page
    (FGP 5057); two FGP image rows with one text on two pages name neither.
  On the local sidecars, with the NLI image list as the build reads it: PGP text copies placed on
  a page go from 5,481 to 6,184 of 11,848 (wholly from 3,424 to 3,186, in part from 2,057 to
  2,998), FGP texts from 20,150 to 19,804 of 52,376. What is no longer placed is what no evidence
  supported: identifier, Bodleian and PGP canvases, joined texts placed whole by their side,
  sections placed by their labels, PDF pages.
- **The API's `excerpt` for an edition hit quoted the start of the edition**, which can be another
  page or fragment; it now quotes the edition's text on the hit's page, also in a saved search's
  JSON export.
- **The desktop's Excel export linked an unplaced edition hit to page 1's image**; that cell is now
  empty, as on the website.
- **The research skill:** every script writes UTF-8, so its output no longer stops on Windows when
  redirected (`search.py`, `browse.py`, `stage.py`, `parallels.py`, `package_skill.py` and the rest);
  stderr keeps its error policy. A page first found in a translation and then in the manuscript's own
  text now carries that text's edition, so following it reads what matched. The formatter's browse
  links open the page and the text that matched (`page`, `volume_ie`, `version`), and its output lists
  the matches found only in a translation.

### Documentation
- Browse's `edition.page_identified` is the whole text's: true only when the index places all of
  it on one page (`docs/SEARCH_API.md`, the skill's contract and `SKILL.md` said it was the search
  item's). The search item's `uid` is not a page's when `page_identified` is false; `members` of a
  folded result include the folded results' members, each with its own locator.

### Deploy
- Code first, then rebuild and deploy the editions index (`scripts/deploy_editions_index.ps1`);
  until then the server keeps the builder-4 index and logs that the builder changed. The desktop
  rebuilds its index itself.
