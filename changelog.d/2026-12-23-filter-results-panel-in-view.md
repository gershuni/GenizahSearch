## [Unreleased] -- Filter Results opens where the reader is (web, branch `claude/genizah-llm-transcription-release-655065`)

### Fixed
- **Filter Results opened out of sight.** Its button stays at the top while the results scroll, but the
  panel opened over the list's start, so far down the list nothing seemed to happen. The panel now opens
  in the bar that stays, under its button; taller than the window has room for, it scrolls inside
  (`web/pages/search.py`, `web/static/common.css` `.results-filters-panel`).
