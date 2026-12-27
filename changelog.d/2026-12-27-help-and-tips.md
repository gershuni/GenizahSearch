## [Unreleased] -- Help and tips on the measuring tools (web + desktop, branch `claude/help-and-tips`)

### Added

- **Help, in both apps, tells of the new tools**: Measure and What fits in a gap under Browse by Shelfmark; Same scale, true
  size and Extend the lines under Fragment Puzzle; on the website also Extend the lines in the Joins Lab's Compare. Each is
  there only while its tool is (`web/pages/help.py::_measuring_bullets`, `_puzzle_sizes`; in `Help.html` between the
  `IMAGE_SCALE` and `GAP_TOOL` marks, which `desktop/help_window.py` reads).
- **Eleven new startup tips in the desktop app**, before the others: the new results, words on the image, Measure, what
  fits in a gap, the Joins Lab's missing words, Compare, scale and line spacing, the Puzzle's scale, the views of Browse by
  Identification, and Print. A tool's tip is shown only where the tool is, and not once its button was used while the amber dot
  was on it (`desktop/startup_tips.py::offered`).
- **The tips start again with a version that has new ones, from the new ones** (`record_start`; tips that were turned off stay
  off), and **Previous tip** goes back along the tips already shown, those of earlier starts too (`TipStrip.step`).
- **A tip after What's New**: at a start that shows the What's New line, the tip comes when the line is closed.

### Fixed

- **Six tips named buttons that are gone**: the Joins Lab's three, Community's, Ktiv's and Browse by Identification's. A test
  now looks for every name in a tip among the words on the screen.
- **Show all tips again** in Settings showed nothing while the What's New line, or another one, was over the tabs: the tip
  waited behind it. It is now in sight at once (`desktop/notice_order.py::OneAtATime.put_first`).
- The desktop's Help told of a second button beside Words on image; it is one button with a menu.
