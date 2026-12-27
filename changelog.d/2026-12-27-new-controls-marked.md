## [Unreleased] -- New buttons are marked for a while (web + desktop, branch `claude/new-controls-marked`)

### Added

- **A new button or switch has an amber dot for the first month after its release**, on the website and in the
  desktop program, until the reader uses it; at most three things at once in one part of an app. A phone's ⋮ has
  the dot while an entry in it is new. The website keeps what was used in the reader's browser (`/reset-hints`
  forgets it), the desktop in the program's settings. A stop of What's New names its controls in `mark`; the rule is
  `shared/new_controls.py`, the marks `web/new_controls.py` and `desktop/new_controls.py`.
- What's New on the website has the measuring tools: Measure on the image, What fits in a gap, the Joins Lab's
  comparison by measurements, and the Fragment Puzzle's true size.
