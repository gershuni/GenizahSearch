## [Unreleased] -- Joins Lab: line spacing beside your fragment's (web, branch `claude/joins-lab-line-spacing`)

Behind `IMAGE_SCALE_ENABLED`, off by default; with it off the lab is as it was.

### Added

- **Each result says how far apart its lines stand** beside those of the reader's fragment, in millimetres:
  similar, different, both numbers with no verdict, or not measured. On the cards, the rows and the table, and in
  Compare over the two images.
- **A sort by line spacing**, the similar ones first, and **a filter in "More filters…" that hides the different
  ones**, off at first. What was not measured always stays, and the page says how many are hidden.
- **Where the reader's own fragment was not measured** the page says so, and the reader can measure it on the
  image: a line drawn over a few gaps between its lines, and how many they are. The marks, the sort and the
  filter then follow that number, with wider bounds, and a link carries it. Where the photograph's scale is not
  known it is set first.
- `shared/line_spacing.py`: the rule and the measurements it was chosen from. Only a page of 8 lines or more
  that another such page of its manuscript bears out counts, and two manuscripts are compared by their closest
  pages: within 15% they are similar, more than 35% apart they are different, which 3 of 100 known physical
  joins are; beside a measurement by hand, 20% and 45%. `FjmsService.get_line_pages_batch` reads the pages of many manuscripts at once.
