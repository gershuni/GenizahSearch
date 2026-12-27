## [Unreleased] -- A scale bar and Measure on the desktop's images (desktop, branch `claude/desktop-image-scale`)

Behind `IMAGE_SCALE_ENABLED`, off by default, as on the website.

### Added

- **A scale bar on the image** in Browse, the Manuscript Viewer, the Joins Lab (the fragment, and both sides of Compare), the
  fullscreen window, All pages and the Reading Desk: 10, 5, 2 or 1 cm by the zoom, millimetres closer in. It follows the zoom
  and the rotation, and is credited beside the image's credit, or on the bar where there is no room for that
  (`desktop/image_scale.py`).
- **Measure**, a button among the image's tools in Browse, the Manuscript Viewer and the Joins Lab: a drag between two points shows
  the distance in centimetres and the angle to the horizontal; either end can be moved again. While it is on, Ctrl and the
  wheel zoom as before, and the middle button, or Space with a drag, moves the image. Esc or the button ends it
  (`desktop/image_measure.py`).
- **A press on a line of writing**, while Measure is on, shows the line's length, the height of its letters and the distance to the
  next line, and the row under the image gives the page in figures. This needs the file of the words' places.
- What was measured is said on the image where it hides the least writing, can be dragged elsewhere, and is closed with × until it
  is asked for again; the row under the image says it either way (`desktop/image_tag.py`, `shared/image_tag.py`).
- **Where the size of the photograph is not known** there is no bar: Measure says so, still shows angles, and offers to set the scale
  by a known length on the ruler in the photograph. It is kept in the program's settings for that photograph only, and every
  window that shows the photograph has it at once.
- The image keeps its size when Measure's row opens and closes, and while Measure is on the words of the text are not enlarged over it.
- The sums are the website's, in Python (`shared/image_ruler.py`, `shared/line_press.py`); a test gives both the same numbers.
