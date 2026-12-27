## [Unreleased] -- Joins Lab: the lines of writing drawn on, in Compare (web, branch `claude/joins-lab-extend-lines`)

Behind `IMAGE_SCALE_ENABLED`, off by default; it needs `WORD_POSITIONS_ENABLED` and `word_positions.db` too.

### Added

- **"Extend the lines"** in the Joins Lab's Compare, off until the reader turns it on: every line of writing is drawn
  on to the edge of its image, so that one fragment can be dragged until its lines meet the other's. The lines move,
  zoom and turn with the image. An image whose lines are not known says so. On a phone it is there when the phone is
  held on its side, where the two images stand side by side.
- `shared/line_guides.py`: where a page's lines go on past the writing, in the direction in which it and its
  neighbours end.
