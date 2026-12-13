## [Unreleased] -- Quick View keeps the version chosen; the next image is ready; the shelf picker leaves nothing behind; Quick View's keys on the card (web, branch `claude/competent-ishizaka-4c600f`)

### Fixed
- **Quick View put the default version back over the one the reader chose** when the page was
  drawn again: on full screen and back, and when the page count of a manuscript without automatic
  text came late. Full screen's text panel also showed the default version, never the chosen one.
  The chosen version now stays over a redraw of its page, named in the chooser, and goes with the
  page (another page or result shows its default); an English translation chosen reads left to
  right in full screen too (`web/pages/search_results.py`, `web/components/version_selector.py`
  `reader_choice`).
- **Each "Pick from the shelf" left its whole dialog in the page**, hidden, with its quick look
  and the place NiceGUI keeps for each, for as long as the page stayed open; "+N more" and the
  picker's own Add to List left that place. Closed, they now go
  (`web/components/shelfmark_tree_picker.py`).

### Added
- **The next result's image is ready in Quick View.** The reader staying on a result for 0.4 s
  has the browser load the next one's first image (its 400-px one, the one Quick View draws
  first, chosen as Quick View will choose it), so moving there shows it from the browser's cache.
- **Quick View on the keyboard-shortcuts card** ("?"): the arrows for the next and previous
  result, Shift and an arrow for the page, F for full screen.
