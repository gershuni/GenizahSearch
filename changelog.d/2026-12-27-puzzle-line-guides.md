## [Unreleased] -- Fragment Puzzle: extend the lines of writing (web, branch `claude/puzzle-line-guides`)

### Added

- **A switch "Extend the lines" in the Fragment Puzzle** (behind two settings, off by default). Each fragment's lines of writing go on as thin lines past its
  two sides, across a neighbour, so that the reader sees which line meets which. They move and turn with the fragment,
  each fragment has its own colour, and they are faint on the fragment itself. The switch is off when the page opens;
  nothing of the lines is saved with a puzzle, and an exported picture has them only while it is on. It is there with
  `IMAGE_SCALE_ENABLED` and `WORD_POSITIONS_ENABLED` both on and the word places file present.
- **A fragment whose lines are not known has none, and the switch says how many such there are.** The reader can draw one
  by dragging along a line of writing ("Draw a line").
- The lines are those of the automatic reading (`shared/line_measure.py`). A line goes on in the direction of its outer half
  and its neighbours'; between two columns it does not (`web/components/puzzle_line_guides.py`).
