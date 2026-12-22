## [Unreleased] -- Browse no longer scrolls sideways in English (web, branch `claude/browse-hidden-title-ltr`)

### Fixed

- **Browse could be scrolled sideways in English.** The page title "Browse Manuscripts" is for
  screen readers only, but its wrapper kept a box as wide as the page from where the column starts,
  so in English it ran past the window's right edge: at 1440 px the page was 1,488 px wide in a
  1,432 px window. The wrapper is now visually hidden as the title is, one pixel square, and screen
  readers still read the title. Hebrew was not affected: there the box ran off the left edge, which
  does not scroll (`web/pages/browse.py`, `.browse-title-wrap`).
- Tests: `tests/test_browse_title_no_overflow.py`; the Browse render smoke reads the rule. Both
  fail on the old rule.
