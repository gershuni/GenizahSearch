## [Unreleased] -- Joins Lab: a page like your fragment's (web, branch `claude/joins-lab-same-book`)

Behind `IMAGE_SCALE_ENABLED`, off by default.

### Added

- **"Similar page: perhaps the same book"** on a result whose page is written as the fragment's is: the same line
  spacing, height of letters, written width and height and number of lines, each within 10%. On the cards, the rows
  and the table, and in Compare; and a sort that brings these first. It hides nothing, and a fragment whose page is
  torn, or was not measured, has no such marks.
- `shared/same_book.py`: the rule and the measurements it was chosen from. Two leaves of one book have the mark in 54
  of 100 cases, look-alikes with no known join in 6, two manuscripts at random in 1.
