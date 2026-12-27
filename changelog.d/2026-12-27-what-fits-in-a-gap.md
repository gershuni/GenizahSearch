## [Unreleased] -- What fits in a gap, on Browse's image (web, branch `claude/gap-tool-bf817c`)

Behind `GAP_TOOL_ENABLED`, off by default.

### Added

- **What fits in a gap**, a tool on Browse's image (on a phone, in the image's menu). A drag across a hole, from one letter in
  sight to the next, says about how many letters it held, counting spaces, as a range. The letters are measured by the
  scribe's own hand on that page, line by line; no scale is needed (`shared/gap_letters.py`).
- **Do these words fit?** Typed words are shown over the gap as wide as this hand would write them, and the tool says that
  they fit, or are too long or too short and by about how many letters; near the edge it says "perhaps".
  They are drawn in Keter Aram Tsova, a square hand after the Aleppo Codex by Yoram Gnat (GPL v2 with the font exception),
  served from `web/static/fonts/keter-aram-tsova/` with its licence and fetched only when the tool is opened.
- **Copies laid over the gap.** A press on a word, or a box round any piece of the image, gives a copy of its ink alone, in
  blue, to move, turn and remove; the next word goes beside the one before it. The photograph is not changed, and the
  copies stay in the reader's browser, for that page only. Over a dark or blue ground, as in Cambridge's photographs, a copy
  is pale yellow.
- A page without an automatic reading is measured by an edition whose words were placed on the image. Where nothing is
  known, the reader marks some clear writing and types what is written there, or how many letters and spaces it has. On a page
  whose words are known a reader may measure by other writing too: the words there are filled in, to correct.
- The range is made to hold about nine times in ten: each page's own words are hidden and guessed, and a page that is harder
  to guess gets a wider range.
- `WordPositionsService.readings` gives a page's automatic readings, and `editions` the editors' with their text; `lines` is
  built on the first.
- The number on the image stands where it hides the least writing: over the gap, under it, or past one of its ends. It can be
  dragged elsewhere, or closed with ×; the row under the image keeps saying it, and has a button that brings it back.
- One tool at a time: this one and Measure turn each other off.
