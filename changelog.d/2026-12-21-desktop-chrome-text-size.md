## [Unreleased] -- Desktop: A+ / A- size the program's own text too (desktop, branch `claude/d5-text-size`)

### Changed

- **One text size for the whole program** (`desktop/theme.py::set_text_level`, `TEXT_STEPS`).
  Settings > Display > Text size, Ctrl+= / Ctrl+- / Ctrl+0 and the A- / A+ buttons beside the tabs
  set one level for the tabs, buttons, menus, column headings and windows as well as for the result
  lists: the program's text grows 0.75 pt a level (about a pixel), the lists' text 2 pt as before.
  The level reaches the widgets with a stylesheet of their own (the application font, then each one
  re-polished), and windows opened later start at it.
- **The corner beside the tabs and the citation strip follow it** (`genizah_app.py`): the Login
  button, the language switch, GenizahSearch.com, the four symbol buttons and A- / A+;
  the version under the side menu; the citation strip, its text and its Copy Citation button. Their
  pixel sizes became offsets from the program's size (`theme.follow_text_size`), and the fixed
  widths and heights grow with the text.
- **The tab names come first.** At the largest size in a window 1280 px wide, Search read "S..."
  in English: the corner cluster now takes at most what the tab names leave
  (`GenizahGUI._fit_corner_row`), and Login and the language switch are as wide as
  their labels rather than Fusion's 80 px (`desktop/widgets::LabelWideButton`). At the normal size
  GenizahSearch.com now fits beside the tabs instead of under More.
- **Browse by Identification follows it** (`create_catalog_browse_tab` and the `_catalog_*` helpers
  that draw its widgets again): the domains, authors and works, the description filter, the
  features, transcriptions and library buttons (at every state: each set 11 px again), Clear All,
  the filter chips, the labels over them, the count and the pages kept 10 to 13 px and fixed
  heights; their sizes are offsets from the program's now, and the heights grow with them. Its
  result table had 12 px in its stylesheet, which wins over a font, so it kept that size under
  the results level that the other result lists followed; it follows it.
- **Its filter chips wrap onto more lines.** The description filter's words sat in one row in a
  column that is at most 400 px wide and never scrolls sideways: at the largest size four words
  did not fit, and each chip was cut. The chips above the results sat in the row of Clear All,
  the hand-offs and the count, so a few of them made the tab wider than the window. Both wrap now,
  those above the results on a line of their own, shown while there are any; a word longer than
  24 letters is cut on its chip and whole in its tooltip. A chip is no wider than its line
  (`desktop/widgets::ElidingChip`, `FlowLayout`): one with a long domain or a wide word shortens its
  label with an ellipsis, never the mark that removes it, and shows it whole in its tooltip. The
  sentence under them ("at least one of ...") and the catalogue's error wrap too: ten words made
  the tab 1,334 px wide at the largest size.
- **Browse by Identification fits its column at any system text size.** At a 15 pt system font
  (Windows' Text size) "Filter Scholarly Transcriptions" needed 299 px in a column of 280 that
  never scrolls sideways. The column's headings and buttons, the two hand-offs above the results
  and a word wider than the sentence's line now shorten with an ellipsis where they do not fit, and
  say themselves whole in their tooltip (`desktop/widgets::ElidingButton`, `FittedLabel`); the
  description filter's mode list is as wide as its longest mode (it had 75 px); the widths and
  heights given to `theme.follow_text_size` grow from the 9 pt base's, so a larger system font no
  longer kept a 26 px button around 15 pt text; and the round "?" grows with its mark and stays
  round (`desktop/help_button.py`).
- **Browse's Reset (rotation) is as wide as its label and its icon**: its greatest width of 60 px
  cut the label at the largest size.
- **The drawn icons grow with the text** (`desktop/widgets/icons.py::set_icon`): an icon is its
  button's text's height at every level, sized again when the text is, and a side given in pixels
  (the corner's) grows as a fixed width does. What measures a button's label counts its icon as
  Qt does: a fixed width that follows the text, also one given before the icon (`theme.refit`),
  and Reset's width. Exit Edit keeps its whole label beside its icon at the largest size.
- **Above Browse by Identification's results, the filters take at most half the tab and scroll
  beyond** (`desktop/widgets/flow_layout.py::CappedScroll`): the chips, the row of Clear All and
  the hand-offs, and the words' sentence. With many filters at the largest size and a 225 % system
  font the chips alone ran to 15 lines, 1,001 px, more than the tab, and the last ones were cut
  with no way to reach them; now every chip is reachable by scrolling, and the results keep the
  rest of the tab.
- **A fixed width or height has room for its label at every size** (`theme.follow_text_size`,
  `theme.label_room`): the sizes it grows are never less than the label needs. Search's export
  formats (XLSX and DOCX were 50 and 60 px), Browse's previous / next manuscript and Go, its globe,
  its lists' close button, its comments and joins buttons, the image toolbar's symbols, the small
  buttons of My Lists and Community, Parallels Search's advanced-boundary button and the
  Manuscript Viewer's Go to Ktiv, page arrows and compact toggle had fixed sizes that cut their
  labels at large sizes; they grow with the text now.
- **Lists, number boxes and panels have room for what they hold at every size.** A list (combo
  box) is as wide as its longest row: Search's position list (capped at 120 px, it showed only
  the common beginning of two rows), Settings' Language, Restore State, Menu and Text size lists
  (fixed at 140 px), Community's type list, Browse's version list and Parallels Search's method
  list (`theme.label_room` measures a list by its rows). The number boxes of Settings' History
  Limit, the Manuscript Viewer's page and the Variants row's x1-x3, Settings' OK and Cancel and
  its transcription A- / A+ grow with the text. Search and Pause share one slot whose width
  follows the text size, Search's own and Stop's beside Pause, and Pause grows with its glyph
  (`desktop/search_row1.py::fit_search_slot`; measured once at 94 and 34 px, Stop no longer fitted
  beside Pause at the largest sizes). My Lists' collapsed preview is as wide as the button that
  opens it again (it was 32 px and cut it), and the open preview never narrower than what it holds
  (Save Changes was squeezed to a sliver); Community's header is as tall as its buttons (30 px cut
  its "?" and Register). A list whose font changes measures its least width again
  (`theme.set_text_level`: Qt keeps a list's least width from its old font, and a crowded row
  squeezed Parallels Search's lists under their rows after a larger size was chosen); a size that
  follows other widgets is fitted again when the font changes (`desktop/widgets::on_font_change`,
  `grow_with_text`).
- **Search's first row, Parallels Search's method and paragraph rows and My Lists' bars wrap**
  (`desktop/widgets/flow_layout.py`, `desktop/search_row1.py`). At the largest size and a 225 %
  system font their controls together were wider than the window: Search's first row needed
  1,265 px, Parallels Search 1,392 and My Lists, its preview open, 2,037, where the main window
  takes 800; with no scroll area they pushed the window wider or were cut at its edge. What does
  not fit now goes to the next line, the last first (in Search: New, where to search, Search, then
  the mode list); the query box keeps at least 160 px grown with the text (400 at that size) on the
  first line beside its label, since it is what is typed in. The wrapping layout keeps a box
  layout's ways: the query box and My Lists' filter take what their line has left, a stretch
  pushes what follows it to the line's end, and a hidden control keeps its room where it is told
  to, so PGP Tags, which hides the row's other controls and keeps their room, leaves the mode list
  where it was on any line. Parallels Search's Pause takes no room while hidden (Search moves aside
  by its width when a search starts). My Lists' open preview is at least 250 px or as wide as what
  it holds (250 grown with the text took 625); its details put a field under its label where
  narrow, and its header's button goes under the title. Advanced's row wraps too: Standard and
  Regex ahead of the four options were 1,131 px of labels in one line; the row's "?" wraps with the
  last option. My Lists' preview wraps the values it shows and shortens only a word wider than its
  line (`desktop/widgets::FittedLabel`), and its tags wrap: the JTS library's whole name took 583 px
  on one line and set the preview's least width, so with the list's heading and buttons a window
  1,024 px wide could not hold the tab. A long list name in the heading is shortened with an
  ellipsis, its colour beside it. Showing an item, the tab now needs 789 px at that size.
- **Where a row takes more lines, the part it is in scrolls down** (`flow_layout.ScrollPane`):
  Parallels Search's pane above the results, Search's top and My Lists' preview and action bar.
  Parallels Search's splitter took the least height of one line a row and its controls ran over
  each other (also at 1,400 px in a window 650 px tall); held at its rows' height instead, the tab
  was 854 px tall at 800 px wide, where the main window's least height is 520, and Search's top,
  while a search ran, 4 px too tall. Each is shown whole where its place has room, as before, and
  at least four lines of text tall where it has not, scrolling for the rest and never sideways (it
  is as wide as its widest control and the scroll bar). At the usual size each row is the one line
  it was and nothing scrolls; narrower than about 1,280 px My Lists' action bar takes two lines,
  where the list of lists used to be squeezed for it (and below some 930 px the tab pushed the
  window wider).
- **The citation strip can narrow again** (`desktop/ui_widgets.py::ElidingLabel`). Its least width
  was the width of the text it showed, already as wide as the strip, so a layout could widen it and
  never narrow it: the main window could not be made narrower than about 1276 px without the strip
  being cut at its edge, and after a larger text size its least width was sometimes 1671 px. It now
  needs room only for an ellipsis, asks for the whole citation, and shortens it again when its font
  changes. What the window's content then needs is the tab names' width (739 px at the largest
  size, measured), under the window's own floor of 800 px on any screen wider than 816 px.
- **What was measured in the old font is measured again** when the size changes: Search's mode
  list keeps the width of its longest name (`desktop/search_row1.py::fit_mode_list_width`, it was
  cut at a larger size); the side menu decides again whether its names fit in its share of the
  window (`SideNav._refit`; before, only a resize did); and a role button's 80 px floor is given or
  taken back (`theme.set_text_level`). Help's own A- / A+ is a step above the program's size, and
  stays one when the program's size changes while Help is open, in either order
  (`desktop/help_window.py`): a change made before Help was zoomed was saved as Help's zoom and
  added again at the next start, and one made after left Help's text where it was and saved its
  zoom as smaller by the program's step. Help keeps the zoom it was given, not the size a limit held
  its text at (6 pt: a smaller program size and Settings' Cancel cost it a step), and saves that
  zoom, so Help opened after a restart draws what the window kept open draws (closed while the
  limit held it, Help came back a step larger); a saved zoom past every limit is held to one.
  A- and A+ stop at 6 and 40 pt from the program's 0.75-point sizes too (A- took a whole point,
  to 5.75; A+ stopped at 39.75).
- **Wording:** the setting is "Text size:" / "גודל הטקסט:" (was "Text size in result lists:"), its
  tooltip and Help's Text size section say what it sizes now (the program's text, some small
  labels keeping their size, rather than the whole program), including that on the Browse by
  Shelfmark tab the A- / A+ beside the tabs size the transcription, as the keys do.
- Tests (`tests/test_chrome_text_size_qt.py`, `tests/test_help_window_qt.py`,
  `tests/test_text_size.py`): the tab names, shown, stay whole after the window's own handler
  raises the size; the mode list, the side menu and a role button's floor follow a new size both
  ways; Help keeps a zoom of its own and not the program's, the program's size changed before or
  after Help's own, a Ctrl+wheel zoom, a change that reaches the 6 pt limit and back, closing Help
  there and opening it again, a saved zoom past the limits, A- and A+ at a fractional size;
  Browse by Identification takes no pixel size in any of its methods, and its filter buttons
  (through each state) and chips are drawn at the largest size; four words' chips lie whole inside
  the column at its widest and narrowest, at the normal and largest sizes, and the chips above the
  results wrap within the tab and add nothing to its width; a chip wider than its column or the tab
  is shortened to fit, painted with its mark; ten words' sentence and the error wrap and add nothing
  to the tab's width (the error less than half its own); the font fallback is tested without
  the base an earlier test left. One test builds the tab at the largest system text size Windows
  offers (225 %, 20.25 pt) and the largest level, in English and Hebrew, with every value a user
  types long, at each filter's states and with the catalogue's error: every widget of the column
  and above the results lies within its column, none has less room than it needs, the tab is no
  wider than with short values, and no widget needs more room for long values than for short ones;
  down, every widget lies in the tab or in a scroll area that reaches it.
  A shortened button and label paint what they say, an ellipsis at the least, at thirty sizes.
  `tests/test_text_fits_its_room_qt.py` builds Browse by Identification, Browse, Parallels Search,
  Search, My Lists, Community, the Manuscript Viewer, every tab of Settings and Help's window at
  that size, and built at the normal size then grown to it, in English and Hebrew, in each state
  that shows other widgets (a search running, each search mode, Lab Mode, the letter-level
  options, the preview collapsed, Browse editing, View All, its lists and its Info, the Viewer
  compact and editing, Exit Edit with its icon): every visible button with a label, and every label, number box and text box with a
  fixed or capped size, other than those that shorten or wrap their text and the parameters' "?",
  has room for its whole text and its icon; every drawn icon is its text's size now; every list is
  as wide as its longest row; and every widget lies inside what holds it. In Windows' own font, where it is installed, Search (also while a search
  runs, and in Advanced with Standard and with Regex), Parallels Search (also with the letter-level
  options) and My Lists (also showing an item: the JTS library's whole name, a long list's name as
  the heading, a system ID, lists and tags) keep every control inside the tab at 800, 900, 1,024
  and 1,400 px at that size, the tab as wide as asked, every control inside what holds it, the
  query box at its least width or more and no room for a hidden Pause; at 800 x 520 and 800 x 600
  Search (also running and in Advanced), Parallels Search (also with the letter-level options) and
  My Lists showing an item are as tall as asked, every control lies inside the tab or inside the
  scrolled content, which scrolls to its end and never sideways, and no two controls cover each
  other; PGP Tags keeps the mode list in place where the row wraps; at the usual size each row is
  one line at 1,280 and 1,400 px and each scrolling part is shown whole with no scroll bar,
  Search's top as tall as its rows. `tests/test_regex_switch_desktop_qt.py`: Advanced's last
  option and the row's "?" wrap as one. `tests/test_chrome_text_size_qt.py`: a drawn icon is
  its text's size at every level, made at the first or at the level, and a fixed width given before
  it, and Reset's width, hold the label and the icon. `tests/test_flow_layout.py`: the capped scroll area takes its share of the window and
  scrolls to the last item; a stretch pushes what follows it to the line's end and has no room or
  spacing of its own, an item with a stretch takes what its line has left and wraps at its least
  width, a hidden widget keeps its room only where its size policy says so, and a scroll pane in a
  splitter is never shorter than its rows, scrolls down to them at its least height of a few lines
  and never sideways, and is shown whole once one line holds its row.

Some small labels keep a size in pixels (the 11 px rules in the Search and Browse toolbars among
them); Help and the setting's tooltip say so.
