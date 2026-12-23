## [Unreleased] -- The badges on a search result open a menu (web, branch `claude/search-badge-menus`)

### Added
- **A menu on each coloured badge of a result**: library, PGP, scholarly transcription, domain (and
  "+2" for a manuscript's further domains) and Printed. It offers "show only these", "hide these",
  the way back from a filter that is on, and "Open in Browse by Identification" in a new tab. The
  badges were plain labels inside the card's clickable area, so a click on one opened or closed the
  card (`web/pages/search_badge_menus.py`; the menu is built when it opens).
- **"Show only this domain".** The domain filter could only hide. Its button and the count line then
  name the domain ("Piyyut only") instead of counting the hidden ones.
- **Browse by Identification takes a library, PGP and scholarly transcriptions in its address**:
  `library=CUL,JTS`, `pgp=yes|no`, `editions=yes|no` (`web/pages/catalog_browse.py::availability_from_address`).
  Such an address is the whole state of the page: the last visit's filters do not come back with it,
  and it is not saved over the reader's own. The page writes these filters into its address too.

### Changed
- The scholarly transcription sign marks a manuscript, and its filter asks about the result's page.
  Where that page has none, the menu says so and does not offer the filter, which would hide the
  very result that was clicked.
- Hiding a domain keeps results that also have another one, as before; a note now says so when the
  result clicked is one of them.

### Fixed
- **The library badge could not be read on the dark theme** (1.3:1; now 6.5:1), and the PGP badge had
  no ground of its own in any theme (its colour names did not exist). All the badges are at least
  4.5:1 in the three themes.
- With a field of the filter panel set, the domain filter was dropped, and the excluded manuscripts
  came back while their exclusion still showed as active (part of GS-293).
- A result with a long domain name ran past the edge of the screen, and widened the page, from 641px
  to about 1100px (the compact list). Its badges now go on to a second line.
- Applying the library or the domain filter in its window brought back the results excluded from the
  word search.
- The test of the Space key on the results looked for the script the page had before it scrolled as one.
