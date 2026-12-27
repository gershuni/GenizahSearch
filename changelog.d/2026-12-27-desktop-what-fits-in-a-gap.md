## [Unreleased] -- What fits in a gap, on the desktop's images (desktop, branch `claude/desktop-gap-tool`)

Behind `GAP_TOOL_ENABLED`, off by default, as on the website. It needs no `IMAGE_SCALE_ENABLED`.

### Added

- **What fits in a gap**, a button among the image's tools in Browse, the Manuscript Viewer and the Joins Lab's own fragment. A
  drag across a hole, from one letter in sight to the next, says about how many letters it held, counting spaces, as a range
  (`desktop/gap_tool.py`).
- **Do these words fit?** Typed words are drawn over the gap as wide as this hand would write them, and the row under the image
  says that they fit, perhaps, or are too long or too short and by about how many letters. They are drawn in Keter Aram Tsova, as
  on the website: `shared/fonts/keter-aram-tsova/` has the released TTF, which Qt reads (it does not read the website's WOFF2),
  with its licence, and the file is read when the tool is first opened.
- **Copies laid over the gap.** A press on a word, or a box round any piece of the image, gives a copy of its ink alone, to move,
  turn and remove with the mouse or the keyboard; the next goes beside the one before it. The photograph is not changed.
- What was laid on an image is there when the image is opened again, in any window, also after the program was closed. It is kept
  in a small file of the program's own (`gaps.json`), for the last 40 images, and is in no list, note or export.
- The number on the image stands where it hides the least writing, can be dragged elsewhere, and is closed with × until it is asked
  for again; the row under the image says it either way.
- A page without word places is measured by an edition whose words were placed, else by clear writing the reader marks; on any page
  the reader may measure by other writing.
- One tool at a time: this one and Measure turn each other off. The image keeps its size when the row opens, changes and closes.
- The sums are the website's, in Python (`shared/gap_tool.py`); a test gives both the same numbers.

### Changed

- What Measure and this tool have in common moved from `desktop/image_measure.py` to `desktop/image_tool.py`, with nothing changed
  for the reader. The website's reading of a page's hand moved to `shared/gap_tool.py::page_hands`.
