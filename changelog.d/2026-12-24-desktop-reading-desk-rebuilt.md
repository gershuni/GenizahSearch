## [Unreleased] -- Desktop: the Reading Desk rebuilt, one bar to add manuscripts from (desktop, branch `claude/reading-desk`)

### Changed

- **The way in is "Reading Desk", beside Page and All pages** in Browse by Shelfmark. It opens with the
  manuscript on show, and with the one typed in the Go to box. It was "Add to View" on the
  manuscript's card.
- **The desk has one bar** (`desktop/reading_desk_bar.py`, new) in the place of the manuscript's card and
  the page bar, which stayed over it and acted on one manuscript: how many manuscripts are on the
  desk, the ways to add one beside each other, the Puzzle and Back to Page View. What was added is said
  in the status bar and brought into sight.
- **The images** (`desktop/reading_desk_images.py`): the three views are over them, each image's controls
  in one line above it, "Add a manuscript" under the thumbnails. The images' side is drawn in the
  window's own light or dark theme; it was dark in both.
- **Over each text is one line**: the shelfmark, which opens the manuscript in Browse, and its version,
  which opens the list of its versions. It had words in brackets and a window to choose in.
- **All images: the two sides go manuscript by manuscript.** They went by their whole lengths, and the
  images of one manuscript stood beside another's text.

### Added

- **Add from what was viewed lately**: "Recently Viewed" on the desk's bar, and from there the whole list.
- The desk's box takes a system number and an FL number too, as Browse's does.

### Fixed

- A manuscript still loading when the desk was opened drew its page over the desk's texts.
- "Loading..." stands in the place of images whose list is on its way; it said there were none.
- A text with several spaces in a row, as in many editions, had no line numbers.
- Browse's keys for the next page and manuscript do nothing on the desk.

Help's Reading Desk section, the startup tip and the architecture page say so. Tests:
`tests/test_desktop_reading_desk_bar_qt.py`, `tests/test_desktop_reading_desk_qt.py`.
