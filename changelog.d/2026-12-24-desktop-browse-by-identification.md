## [Unreleased] -- Desktop: Browse by Identification rearranged (desktop, branch `claude/desktop-browse-identification`)

### Changed

- **What narrows the list is on one card over it** (`desktop/catalog_browse.py`, new): the words of the
  catalogue's description, library, PGP, scholarly transcription and the manuscript features. Each button
  says what it is set to and opens its choices; the PGP and transcription ones went round three states at
  each press. What is on stands under them, one chip each, with Clear the filters after the last.
- **The column is domain, author and work**, all three in sight, each list scrolling by itself. The three
  were in a scroll area with five more controls. A row's number stands at the end of the row, and the
  domains open closed.
- **One line over the table** says how many shelfmarks there are and which are shown, with the arrows to
  the next page beside it; the row of page buttons under the table is gone. A row's two buttons are
  always in sight. Domain and Identification share the table's room.
- **The description's text is an Exact phrase, All words, Any of the words or Without the words**, as in
  the title filters. Exact phrase is first and the default. "ketubba Fustat" under All words was one
  phrase; now each is a word of its own, and commas keep phrases together.

### Fixed

- **The list no longer stays on "Loading..."** when the tab is the first one opened, and the domains
  appear once they are read, not seconds later. In Hebrew the first list right after the start took two to
  three times as long as in English: the features' Hebrew names were read beside the catalogue, and now
  wait for the list (`desktop/catalog_warmup.py`).
- **"Search in these results" carries the description's words** (GS-284); it searched the manuscripts the
  words had left out too. PGP, scholarly transcription and left-out libraries are not applied there, and
  the program says so.
- A domain's chip is in the interface's language.
- A catalogue that could not be read offers Retry.
