## [Unreleased] -- Help and tips on the measuring tools (web + desktop, branch `claude/help-and-tips`)

### Added

- **Help, in both apps, tells of the new tools**: Measure and What fits in a gap under Browse by Shelfmark; Same scale, true
  size and Extend the lines under Fragment Puzzle; on the website also Extend the lines in the Joins Lab's Compare. Each is
  there only while its tool is (`web/pages/help.py::_measuring_bullets`, `_puzzle_sizes`; in `Help.html` between the
  `IMAGE_SCALE` and `GAP_TOOL` marks, which `desktop/help_window.py` reads).
- **Ten new startup tips in the desktop app**, right after the first five: the new results, words on the image, Measure, what
  fits in a gap, the Joins Lab's missing words, scale and line spacing, the Puzzle's scale, the views of Browse by
  Identification, and Print. A tool's tip is shown only where the tool is, and not once its button was used while the amber dot
  was on it (`desktop/startup_tips.py::offered`).

### Fixed

- **Six tips named buttons that are gone**: the Joins Lab's three, Community's, Ktiv's and Browse by Identification's. A test
  now looks for every name in a tip among the words on the screen.
- The desktop's Help told of a second button beside Words on image; it is one button with a menu.
