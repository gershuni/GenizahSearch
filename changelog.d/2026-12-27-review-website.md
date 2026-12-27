## [Unreleased] -- The website: faults found in a review (web, branch `claude/fix-review-c`)

### Fixed

- **Fragment Puzzle: a fragment from Cambridge's library shows the page its label names.** The first image was found by
  the place in Cambridge's own list, and the pages turned to by the record's: in some Mosseri manuscripts, whose list is
  longer, another page's photograph stood under the label, or none (`web/puzzle_folios.py`, `/api/puzzle_ext_image`).
- **Fragment Puzzle: fragments that are selected together are saved as they are seen.** Resized or turned as one
  selection, and saved while still selected, they opened again at another size and angle.
- **Fragment Puzzle, with "Same scale" on:**
  - a fragment added after all were resized together is not moved or resized by Undo;
  - a saved fragment whose image comes late, or not at all, keeps its place among the others when they are resized;
  - resizing all together stops before a fragment becomes too small to be saved, or too large to be drawn.
- **Fragment Puzzle, "Extend the lines":** the lines of a photograph that the library gives upside down are turned
  with it, and there are none where the writing does not lie under them.
- **Browse and Quick View do not show Cambridge's image under the National Library's name** for a moment, where the National
  Library gives none. The small image drawn first was taken for one of a list, which says nothing of its source.
- **Joins Lab: a link has the line spacing the reader measured only for its own fragment.** After going on to another
  fragment, the link and the address still held the number and the measurement of the one before.
- **Joins Lab, Compare:** the note on an image can be closed also while the measuring tool is on.
- **The tour of What's New leaves other tabs alone.** Its example search took the place of the reader's own results in the
  export files, and a join that waited for its sign-in in another tab was dropped. The example's results are exported once the
  reader has done something on its page.
- **The tour's ring stays** when the next step points at the same button, as on a phone; and its steps on measuring are shown
  only where the word places are there, and the Puzzle's only where the Puzzle is on.
- **Community, "Mine", says when the updates could not be read**, as the desktop does; it showed nothing.
- **The amber marks on new controls:** what is used in two open tabs is remembered from both.

### Changed

- `/api/puzzle_photo_size` and `/api/puzzle_lines` count against the image limits per address, as `/api/puzzle_folios` does
  (`web/image_proxy_limits.py`).
