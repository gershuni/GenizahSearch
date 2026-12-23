## [Unreleased] -- Browse with no manuscript open says where to start (web, branch `claude/browse-start-page`)

### Changed
- **Browse's start page.** With no manuscript open, Browse showed one line and three shelfmarks in
  an empty page. Under the shelfmark box it now says what to type, with three shelfmarks to click
  and the NLI system number as the other way in, then three panels side by side, stacked on a
  phone (`web/pages/browse_start.py`):
  - **Recently Viewed**: a signed-in reader's Recently Viewed list (the one My Lists keeps, with a
    link there); a guest's, the manuscripts opened in this browser (kept in the browser's own
    storage, their system numbers alone; nothing is kept on the server). Each with its library and
    catalogue title; none yet, a line saying they will be listed here.
  - **Start from a collection**: the seven largest libraries in the shelf tree, with their
    manuscript counts as Pick from the shelf shows them; a click opens Pick from the shelf at that
    library. Not shown where the shelf tree is not served.
  - **Not sure where to start?**: a random fragment (as on About) and three manuscripts with a
    line on each.
- Hebrew: the lead line reads "הזינו מספר מדף כדי לעיין בכתב היד" (plural, as the site addresses
  its readers).

### Added
- **Recently Viewed with a manuscript open.** A clock beside Pick from the shelf (on the green
  card; a phone's in the lookup bar) opens the same list, read again each time it opens, the
  manuscript open left out; a click opens one. Search has the same clock for its history.
- **Start over / התחל מחדש.** Browse had no way back to its start page: `/browse` always opens the
  last manuscript and Reading Desk again. Start over, on the green card's line (a phone's ⋮ menu,
  last), closes the manuscript and the Reading Desk, forgets the place kept for the next visit and
  shows the start page; what was open stays in Recently Viewed. The path line under the title
  begins with the page's own name, Browse by Shelfmark, which does the same.
