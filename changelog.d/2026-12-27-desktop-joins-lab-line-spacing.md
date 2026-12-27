## [Unreleased] -- Joins Lab: line spacing and similar pages (desktop, branch `claude/desktop-lab-measures`)

Behind `IMAGE_SCALE_ENABLED`, off by default, as on the website; with it off the lab is as it was and nothing is read.

### Added

- **Each result says how far apart its lines stand** beside those of the reader's fragment, in millimetres: similar,
  different, both numbers with no verdict, or not measured; and **"Similar page: perhaps the same book"** where a page
  of it is written as the fragment's is. With the images, in two columns of the table, and in Compare.
- **Sorts by line spacing and by similar page**, and beside "Only visual similarity suggestions" **a box that hides a different
  line spacing**, with how many. What was not measured stays, and the lab says how many are hidden and that
  line spacing is not known for every fragment.
- Where FGP has no line spacing it is computed, for the first 300 results, after the results are on show. Needs
  `WORD_POSITIONS_ENABLED` and `word_positions.db`; without them only FGP's is there.
- The lab can take the reader's own measurement of a fragment (`JoinWorkbenchWindow.take_line_spacing`), and keeps it
  with its session; the button for it shows once the lab is given a measuring tool (`measure_tool`).
- `shared/lab_measures.py`: what is read and said of these, without a window; `desktop/joins_measures.py` draws it.
- Help describes them in the Joins Lab section, while they are on.

### Fixed

- The grey words of the Joins Lab follow a change between light and dark while it is open.
