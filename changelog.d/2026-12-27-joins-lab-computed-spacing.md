## [Unreleased] -- Joins Lab: free rotation, line spacing without a ruler, Browse from your fragment, Esc in Compare (web, branch `claude/joins-lab-computed-spacing`)

### Added

- **Free rotation in the Joins Lab**, for both images of Compare and for the fragment: the **Rotation** button under
  an image opens a slider with its angle, as in Browse, so that the lines of two fragments can be laid level with each
  other. The arrow keys turn it by half a degree; the 90° buttons and Reset View move it. Each image has its own angle,
  and another page or result begins at 0. On a phone the 90° buttons are beside the slider.
- **What is said on Compare's images can be closed**: that the photograph's scale is not known, or its lines.
- **View in Browse** beside the fragment's name in the Joins Lab: the page on show opens in Browse, in a new tab, as
  from each result.

### Fixed

- **Esc closes Compare** after a button in it was pressed as well. It did so only until the first click: NiceGUI's
  key listener leaves out a key pressed while a button has the focus. Esc is now one of the window's own keys
  (`web/components/result_keys.py`), beside the arrows. A menu, another window over Compare and an image in full
  screen are closed first.

### Changed, behind `IMAGE_SCALE_ENABLED` (off by default)

- **The line spacing is computed** where FGP has none to rely on, from the lines the automatic reading found and the
  size of the photograph, so far fewer readers are asked to measure their fragment themselves. A computed page counts
  only when another page of its manuscript, computed or FGP's, says the same. It is then known for 34% of the
  fragments, instead of 27%. Needs `WORD_POSITIONS_ENABLED` and `word_positions.db`; without them it is as before.
- **The page says that line spacing is not known for every fragment**, as it does of visual similarity: over the
  results when they are sorted or filtered by it, and as the tooltip of each mark. The sort by similar page says so
  too. The Help Center's Joins Lab section describes both, while they are on.
- **The filter by line spacing stands over the results**, beside "Only visual similarity suggestions", instead of in
  More filters…: "Hide a different line spacing", with how many of the results it hides or would hide. On a phone it is
  behind the Filter button.
- In Hebrew, line spacing is "מרווח בין השורות", as in Browse.
