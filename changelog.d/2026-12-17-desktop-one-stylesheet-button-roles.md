## [Unreleased] -- One desktop stylesheet: button roles, and disabled buttons that look disabled (desktop, branch `claude/desktop-theme-roles`)

The desktop app styled every widget where it was built: 598 `setStyleSheet` calls in 34 files. The
main action was a different colour in each place (green on Search, blue on Parallels Search and the
registration window, teal and emerald in the update and What's New bars, amber in the tips strip),
and a button with a literal background kept it when disabled: on a start without data, Search and
the Parallels Search run button looked ready and did nothing. Search was bold before a run and
regular during and after it.

### Added
- **`desktop/theme.py`**: the names in one place (the main button's shades, danger, quiet, the disabled background and text, the focus border, one corner radius, one
  padding) and `build_stylesheet()`, which returns the one stylesheet built from them, for a light
  or a dark window.
- **Button roles**, by dynamic property: every rule is scoped `QPushButton[role="primary"]`,
  `[role="danger"]` or `[role="quiet"]`, each with `:hover`, `:pressed`, `:focus` and `:disabled`.
  `theme.set_role(button, role)` sets the property and gives the button the stylesheet; a role
  that changes polishes the button again (Qt reads a property selector only when a widget is
  polished). A role button is as tall and at least as wide as the Fusion buttons beside it. No
  rule names a width: Qt makes a `min-width` in a matching rule, even 0, the widget's least width,
  in place of the one its code set, and a crowded row may squeeze a button to a least width that
  is set, whatever its label needs. So the 80 px floor is a least width on the button, set only
  where the label needs less (`theme._fit_width`); `narrow=True` is for a button that shares a
  fixed slot (Stop beside Pause, Resume), whose width is its code's alone.
  `theme.clear_role(button)` takes a role away, for a button that is a role on one face and has
  its own look on another (Resume and Pause, Exit Edit and Edit).
- `theme.apply(app)`, called once right after `app.setStyle("Fusion")`, notes whether the windows
  are light or dark and restyles the role buttons when Windows switches its app theme while the
  program is open.
- **The stylesheet is set on each role button, not on the application.** With any application
  stylesheet Qt draws every widget through its stylesheet style, which sizes a spin box
  differently from Fusion even when no rule names it (measured: every spin box 15 or 16 px wider).
  Set on the button, it changes that button only: a widget without a role looks exactly as it did.

### Changed
- **The main button is outlined in the website's green.** On the quiet button's background, a
  `#047857` border and `#047857` semibold text on a light window (on a dark one the palest
  green, `#d1fae5`, for the text and a middle one, `#10b981`, for the border: the bright greens
  stood out there more than anything else), a pale green under the mouse; every shade one of the website's `--primary-*`, and
  the label reads at 4.5:1 or more at rest, under the mouse and pressed. Filled with `#047857`
  and with white bold text, it stood out more than anything beside it. Stop keeps its red fill,
  in the same semibold.
- **A fourth role, `toggle`, for a button that is on or off.** Off it looks like a quiet button;
  on, a green border and green text on a pale green (`:checked`), the same weight both ways so
  the button keeps its width. The Translations buttons take it: in Browse (the globe, narrow)
  and the Manuscript Viewer's two. They were filled blue (grey in Browse) when off and green when
  on.
- **Joins looks like a toggle: on when the page has joined fragments.** `theme.set_marked` draws
  any button, tool buttons with a menu included, with the toggle's on or off look in one box (so
  it keeps its size), the menu arrow inside the border, and draws it again on a switch between
  light and dark. Browse's and the Manuscript Viewer's joins buttons take it; they were filled
  green or grey (blue before the page was read).
- **Comments and the library filter keep their colour as a ring and a tint.** Browse's comments
  button was a solid orange square; Browse by Identification's library filter was filled red
  (showing only) or orange (hiding) with white text, and its label is now the window's own
  colour.
- **Cite and Copy link in the Manuscript Viewer are plain tool buttons**, like the row they sit
  in, not dark grey squares.
- **The website link is the program's icon and the site's name.** A globe alone, beside the
  language switch in the tab corner and in the side menu's foot, read as a language switch. In
  the corner it is never shortened to an icon (a narrow row moves it into More whole); in the
  side menu, `NavButton.set_image` shows a picture in place of the glyph.
- **Browse's translations globe keeps its globe.** Switching translations on the Search tab, in
  the Manuscript Viewer or in Settings gave it the label "Translations ON", which its 32 px cut
  to two letters.
- **The "?" that opens Help is an orange ring** (20 x 20, a deeper orange semibold "?", a pale
  orange inside under the mouse and with the keyboard focus), in a light and a dark window alike.
  It was a filled orange circle with a bold white "?", larger than the text beside it
  (`desktop/help_button.py`).
- **The Search tab's "?" is in the tab's corner**, beside row 1 (its left end in Hebrew), as on
  the other tabs; it was at the far end of row 2. It sits outside row 1's box, so PGP Tags, which
  empties that row but for the mode list, keeps it, and Tab reaches it after New.
- **Search and Stop.** Search is the primary role and Stop the danger role, semibold before,
  during and after a run (`theme.set_role` at both starts and in `reset_ui`). The Search slot keeps
  its width.
- **Parallels Search.** Its run button is the same green as Search, no longer blue, and the same
  red while it reads Stop. `desktop/parallels_tab.py::RUN_STYLE` is gone.
- **The main button of each window and bar** is the primary role, and the button beside it the
  quiet role: Login and Register (`desktop/corrections_ui.py`), the usage-statistics question
  (`desktop/consent_dialog.py`), What's New and the update notes (`desktop/update_ui.py`,
  `desktop/version_history.py`), the update, What's New and usage-statistics bars
  (`desktop/update_ui.py`), and the tips strip (`desktop/startup_tips.py`). They take the one
  padding: the buttons of the consent window, What's New and the update notes are 24 px high like
  every other button (they were taller), and the bars' buttons at least 80 px wide.
- **Every other search and submit button is the same main colour.** They were the former green,
  `#27ae60`: the Tabular Search window's Search (`desktop/settings_dialogs.py`); Joins Lab's Find
  Candidates, with the danger role while it reads Stop (`desktop/join_workbench.py`); Resume,
  beside Stop in a paused search (`_apply_pause_state`; Pause keeps its orange); Submit in
  Browse's edit bar, with Save and Cancel beside it as the quiet role; and Submit for Review,
  Submit Correction, Submit Comment, Submit Response, Share, Share Discovery, Save and Create Join
  in the community windows (`desktop/corrections_ui.py`).
- **The red and the grey buttons take the danger and the quiet role.** Danger: Exit Edit in Browse
  (a plain button again when edit mode ends, either way out), Clear All over Browse by
  Identification's filters, and Delete on a discovery. Quiet: Advanced Scoring in Lab Mode's
  panel, and Edit, Pin and Hide beside Delete, so that row is one height with one filled button.
  They were one red, two greys, a blue and a purple; Exit Edit and the discovery's four were
  drawn as a pale gradient under white text.
- **Ten more buttons lose a colour that said nothing.** Add Comment in the comments window (blue)
  and Arrange in Puzzle on a Reading Desk with no puzzle yet (`desktop/reading_desk_puzzles.py`)
  are the main colour: each is the one action there. Open in Puzzle, on a puzzle join in the
  Discoveries Center and on a community join in Fragment Joins (cyan), and Rebuild Lab Index
  beside Advanced Scoring (orange), are the quiet role. Download from Cloud, Upload to Cloud and
  Merge Both in the lists sync window (green, blue and purple, and 10 px taller than Skip beside
  them) and Open file and Open file location in the Manuscript Viewer (blue, 4 px lower than
  their row) are plain buttons, like the ones beside them.

### Removed
- **The Search tab's Translations button.** It stood out in row 2 more than anything a search
  needs. Settings › Display › Show translations, Browse's globe and the Manuscript Viewer's button
  switch translations, and the search results' titles follow each of them (Browse's handler
  refreshes them now; the Search tab's button did). Help says where the switches are.
- **The desktop's own Visual Similarity window, which nothing opened.** Joins Lab's Visual
  Similarity switch took over its work, and the window was kept one cycle with no caller. Gone
  with it, from `genizah_app.py`: the handlers only it called (its fetch and enrichment, open a
  look-alike in Browse, open Fragment Joins on a pair), the search limited to a manuscript's
  look-alikes and its orange strip over the results, which only the window's button could
  start, and the pick-back callback in `desktop/corrections_ui.py`. 672 lines and 24 style
  strings. Kept: `_browse_view_visual_similarity`, and `_vs_add_to_puzzle`, which Joins Lab's
  Add to Puzzle runs through.
- **The look-alike cache, which nothing read** (`desktop/vs_cache.py`). Its readers were in the
  window above. At each start the desktop no longer makes `vs_cache.db` in its data folder or
  asks the website for the version of the look-alike data. A `vs_cache.db` that an earlier
  version made stays where it is; nothing reads it. Joins Lab's Visual Similarity reads the
  look-alike database itself (`shared/visual_similarity_service.py`), as before.

### Fixed
- **A disabled Search or Parallels Search button looks disabled**, in the light and the dark
  Windows app theme: grey, with grey text. So do the buttons that took a role since: Browse's
  edit bar with nothing to save, Advanced Scoring and Rebuild Lab Index while Lab Mode's panel is
  off.
- **A role button keeps its label in a crowded row.** With the floor as a `min-width` of the
  stylesheet, a row short of room squeezed a role button to 80 px whatever its label needed
  (seen on Advanced Scoring in a window 1400 px wide); the floor is now the button's own least
  width, set only for a short label.

### Tests
- `tests/test_desktop_stylesheet_ratchet.py` pins the number of `setStyleSheet` calls under
  `genizah_app.py` and `desktop/` at 495 (500 here, and five fewer with the round help buttons'
  one shape, merged meanwhile): it may fall, with the pin lowered in the same change, and
  never rise.
- `tests/test_desktop_theme.py` (the stylesheet as text, `set_role`, and the call sites in
  `genizah_app.py` read from its syntax tree) and `tests/test_desktop_theme_roles_qt.py` (painted
  pixels on real widgets: each role's colour, the disabled grey, the role change of a shown button,
  sizes, the focus border, the bars, the Search tab as the app builds it, Resume and Pause in
  their fixed slot, a role button in a row too narrow for it, Lab Mode's panel, Browse's edit
  mode entered and left both ways, a discovery's own buttons, the lists sync window, the comments
  window, Open in Puzzle in both lists, the Manuscript Viewer's Open file, and a Reading Desk with
  no puzzle, the Search tab without a Translations button and with its "?" beside row 1 in both
  directions and in PGP Tags, the globe refreshing the search results' titles).
- `tests/test_desktop_similarity_handlers_kept.py`: Joins Lab's Add to Puzzle still reaches the
  puzzle, with the shelfmark, or the id where there is none; and no file of the desktop asks the
  website about look-alikes. The test that read the removed window's source
  (`tests/test_desktop_marks_legend.py`) went with it.
- `tests/test_size_ratchet.py`: the ceilings of `genizah_app.py` follow it down, 38,404 to 37,710
  lines, and `GenizahGUI` 36,097 to 35,398.
- No button is filled with the former green as a look of its own
  (`test_no_action_button_is_filled_with_the_former_green`); the joins buttons, green when a
  manuscript has joins, are a mark of state and stay.

Not changed here: every other style string, among them the Reading Desk bar's buttons (on a bar
of its own colour), the filter chips, Pause's orange, the Manuscript Viewer's Edit while
editing, the puzzle's Publish once published, and the image viewers' dark toolbars.
