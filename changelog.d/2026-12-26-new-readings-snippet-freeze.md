## [Unreleased] -- A result with many breaks no longer stops the program (web + desktop, branch `claude/new-readings-snippet-freeze`)

### Fixed

- **A search that found a page of the newer automatic readings could stop for good**, and on the desktop the whole
  program with it. The snippet of such a result is written again as the page has it, with its points
  (`shared/new_readings.py::as_written`), by a pattern with a gap for each break in the text; where the page did
  not hold the snippet, it tried every combination of the gaps. It is found by its letters now, each piece once at
  each place. A snippet that begins with a break no longer begins with the points of the word before it.
- **Joins Lab, the other side of the leaf (Narrow):** the other side's words are looked for in the manuscripts
  that the first side found, and not in the whole Genizah (`shared/joins_lab.py::apply_cross_side`). A common word
  there takes seconds, and every page that has it counts. Widen asks the whole Genizah, as before.
- **Tests:** `tests/test_new_readings.py`, `tests/test_cross_side_contract.py`.
