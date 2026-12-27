## [Unreleased] -- The desktop Joins Lab's Compare: one scale, the lines of writing, and free rotation (desktop, branch `claude/desktop-compare-one-scale`)

What the website's lab has, behind the same switches: `IMAGE_SCALE_ENABLED`, off by default, and for the lines also the
word places file (`WORD_POSITIONS_ENABLED`, on in the desktop app when unset). The free rotation needs neither.

### Added

- **Compare shows the two fragments at one scale** where both photographs were measured: the switch "Same scale", one scale
  bar for the two, and a zoom of either zooms both. Dragging and turning stay each image's own, and an image can be
  dragged also when it is whole. Where one was not measured, or the image is not the photograph that was, the image says so and
  a button under it opens the way to set its scale by hand (`desktop/joins_pair.py`).
- **"Extend the lines", a switch in Compare**, off at first. Each fragment's lines of writing go on as thin lines, in a colour
  of its own, past its edges and across into the other image as far as the writing there; they follow the zoom, the drag and the
  rotation of both (`desktop/joins_line_guides.py`).
- **Free rotation of each image in Compare**: a slider among its tools with the angle beside it, half a degree at a time by the
  wheel or the arrow keys, for laying the lines of two fragments level. Zoomed in, the image turns about what is seen of it
  (`desktop/image_turn.py`).
- **"Measure it on the image"** beside the line that says the lab's fragment was not measured: a drag across some lines of
  writing and the number of the gaps between them give its line spacing, which the marks, the sort and the filter then use
  (`desktop/measure_spacing.py`).
- Help describes them in the Joins Lab section.

### Fixed

- **A new page or fragment is shown upright in the Joins Lab** after the one before it was turned: it was drawn at the old
  angle, while the program held it to be upright (`desktop/viewers.py`).
- The fullscreen window opens at the image's exact angle, and turning it there by a quarter keeps the half degree.

### Changed

- `shared/puzzle_true_size.py` takes the length of a scale bar from `shared/image_ruler.py`; no number changed.
