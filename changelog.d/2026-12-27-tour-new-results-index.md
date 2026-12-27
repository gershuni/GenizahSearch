## [Unreleased] -- What's New tour: new results while the scholarly transcriptions are prepared, and whole messages (desktop, branch `claude/review-fixes`)

### Fixed

- "Matched in / What's new" is offered only for a search of the scholarly transcriptions too, and after an update of
  their data the program prepares them for search again, for some minutes. A search made meanwhile had no such filter,
  and the tour (and a tip's "Show me") said only that it was not on the screen. They now say why: that the
  transcriptions are being prepared, that they are ready and the search can be run again (with a ring round "Search"),
  or that another choice is needed in "Transcriptions". The tour's own search is run again by itself once they are ready.
- A line over the tabs whose message grows is always shown whole. After a search its second line could stay cut off
  until the window was resized.
