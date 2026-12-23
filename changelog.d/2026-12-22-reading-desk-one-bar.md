## [Unreleased] -- The Reading Desk in one bar (web, branch `claude/reading-desk-bars`)

### Changed

- **The Reading Desk has one bar above its panes, where it had two** (`web/pages/browse_toolbars.py::desk_bar`,
  `web/pages/browse.py`): the desk's green heading (its name, how many fragments, Open in Puzzle,
  Back to Page View) and the add bar under it (the shelfmark box, Add, Pick from the shelf, Add
  from List, and the count again) are one light bar, as the manuscript page's bars: the desk's name
  and its count once; what adds to it; Open in Puzzle and Back to Page View. Nothing was removed.
  Each group wraps whole: one line where it fits with every tool named; narrower, one line still,
  Pick from the shelf, Add from List and Open in Puzzle as icons (their names kept as aria-label
  and tooltip; measured for a desk with and without Open in Puzzle, in either language); narrower
  still, two lines (the name and the way out, then what adds, named again); on a phone the name
  and the way back on the first line, the box and its tools, as icons, on the second. At 1440px
  the images start about 120px higher.
- **Add to Reading Desk is in the page bar's view switch**: One page, All pages, Reading mode,
  Reading Desk (`web/pages/browse_toolbars.py::view_switch`), where it was an icon among the
  manuscript's actions on the green card (owner's request, 2026-12-22). A phone keeps it in the
  card's ⋮ menu. The page bar's tools give up their words for icons where the first line has room
  for the icons only (re-measured with the new option), and wrap, named, where it has not.
- **"1 fragment"**, where the count read "1 fragments" (Hebrew "קטע אחד"; `desk_count`).
- **Each text's version chooser is on its fragment's row**, between the fragment's name and its
  move and remove buttons, where it was a row of its own under it. A text pane narrower than about
  540px gives it the row's second line; the move and remove buttons wrap together, never one alone.
- New string: "1 fragment".
