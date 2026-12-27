## [Unreleased] -- A press on a line of writing measures it, on Browse's image (web, branch `claude/browse-measure-a-line-197d01`)

Behind `IMAGE_SCALE_ENABLED` and `WORD_POSITIONS_ENABLED` together, both off by default.

### Added

- **While Measure is on, a press on a line of writing** (without dragging) marks the line on the image and shows its length,
  the height of its letters and the distance to the next line. A drag between two points works as before
  (`web/static/js/line_measure.js`, `web/components/line_measure.py`).
- **The page in figures**, under the image: the number of lines, the average line spacing, the height of the letters, and the
  width and height of the written area; for two columns or two pages, each one's lines and area.
- What was measured is said on the image where it hides the least writing, can be dragged elsewhere, and is closed with × until it
  is asked for again; it is said outside the image either way (`web/static/js/image_tag.js`, for a line that is drawn too).
- Where the size of the photograph is not known the row says so and points to the scale set by hand; where the lines are not
  marked it says that, and gives the Friedberg Genizah Project's figures for the page where there are any
  (`shared/fgp_writing.py`, `FjmsService.get_photo_writing`).
- `shared/line_measure.py`: the geometry alone, from outlines of lines and words. A line is measured along itself, slanted or
  curved; the distance between lines across the writing, and never between columns; an addition between two lines, a pencilled
  shelfmark and stains are not counted. `WordPositionsService.lines` gives a page's, from the automatic reading.
- The height of the letters is measured on the image's own pixels: the outlines run from the highest stroke to the lowest,
  1.2 to 2.3 times the height of the letters.
