## [Unreleased] -- Quick View's full screen takes the whole screen (web, branch `claude/competent-ishizaka-4c600f`)

### Fixed
- **Full screen in the search page's Quick View hardly changed anything.** Quick View already
  fills the window, and its Full screen button only hid the info bar: the text and image kept the
  content's width cap (1152 px of a 1600 px window, measured 2026-12-13) and the image gained 60 px
  of height. Full screen now drops the cap, so the two panels take the whole width, and asks for
  the browser's own full screen in the click, as Fragment Puzzle's full screen does
  (`web/pages/search_results.py::_QUICK_VIEW_FULLSCREEN_JS`). Exit, the header button again, or
  Esc leave both; closing Quick View leaves the browser's full screen too. Where the browser does
  not allow it (an iPhone, a page inside a frame), the panels still take the whole window. The
  header button shows Exit Fullscreen while it is on.
