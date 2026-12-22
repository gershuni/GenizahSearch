## [Unreleased] -- Desktop: the website's icons in place of emoji in the main window and the Manuscript Viewer, or the emoji as before (desktop, branch `claude/desk-icons`)

- **The side menu** draws the website's own tool drawings (Search, Parallels Search, Pick from
  the shelf, Catalogue Search, Lists, Community, Fragment Puzzle, Find joins) and Material's
  icons for the rest (My Library, Go to, Help, keyboard shortcuts, What's New, Settings, sign in,
  language, the menu button), as on the website.
- **The tab bar's corner**: the menu, keyboard shortcuts, Fragment Puzzle, Joins Lab and
  Settings draw icons. The version is no longer there: the window's title, About and Settings
  show it, Settings offers the update check, and a narrow window no longer gets a More menu that
  holds the version alone. In a narrow window the website link shrinks to the program's icon
  before anything moves into More. The side menu keeps its version line.
- **The Manuscript Viewer and Browse**: Browse, Parallels, List (a star, hollow or full),
  Puzzle, Find joins, Info, the image and text toggles, the translations toggle (the website's
  translate icon in place of the globe), bibliography, Catalog, Measurements, copy link, joins,
  cite, Comment, Corrections, comments, Edit (and Exit Edit in Browse), Save, Submit, Go to
  Ktiv, Visual Similarity, the library and catalogue links, Add to View and closing the lists
  panel draw icons; their labels keep their words. The image controls too: rotate, reset,
  fullscreen, the adjustments (the website's tune icon in place of the gear), invert, Ktiv and
  the library link, and the Reading Desk's adjustments. A correction's status in the version
  chooser is the website's icon in its colour (draft, pending, approved, rejected), and it stays
  when the scholarly transcriptions arrive and the chooser is filled again; each label says its
  status in words, an approved correction's too ("Approved - name (date)", where only its ✅ said
  it), so the closed chooser still says it. Visual
  Similarity draws the website's look-alike icon, not the eye, which is View on the results'
  rows. The joins button, when the page has joined fragments, has a green border twice as wide,
  as the website rings its own: the pale green alone was easy to miss.
- **The results tables**: the buttons on each row of the Search results, Browse by
  Identification's results and Personal Lists draw the website's icons: view (an eye), Browse
  (an open book), copy, add to the puzzle, remove, and the list star. The star is amber, hollow
  or full, as on the website, on the rows and on Browse's and the Manuscript Viewer's List
  buttons; the List buttons of Search and Parallels Search, which add the checked rows, keep a
  hollow star. The search history's star, which saves a search, keeps its row's colours (grey,
  gold when saved, white on the highlighted row); in Classic it is the ☆ / ★ it was, text that
  takes those colours, not the list star's ⭐ emoji.
  Personal Lists' Edit, Delete and Add from the shelf, and the Recent list, draw icons too.
- **The Search tab**: its settings, the paragraph search's settings and Search within the results.
- **Community**: each post's kind is the website's icon in its colour (a discovery's light bulb,
  a question, an identification, a note); pinned posts say so in words before the title, where
  the 📌 stood, so a long title cut at the row's end keeps it in sight, and the tooltip says it
  after the kind ("[hidden]", for the admins, beside it). A correction's status,
  each comment (a speech bubble), the joins and puzzles lists, the empty lists and the
  right-click menus draw icons.
  The account line above the lists is words alone.
- An icon is painted in the colour of its button's label: the role's or the marked look's, the
  palette's otherwise, grey when disabled, and it follows a switch between light and dark. In
  right-to-left, icons that point along the line (Submit's arrow) are mirrored; the tool drawings
  never are.
- A row short of room still shrinks a button with a drawn icon to the icon alone, as it did to
  the emoji, before anything moves into More (`desktop/widgets/overflow_row.py`).
- **Settings > Display > Icons** chooses the style: *Modern* (the default, the website's
  icons) or *Classic*, the emoji the buttons showed before. One painter draws both in the same
  place, so labels, sizes and rows short of room behave the same in each, and the switch applies
  at once; Cancel and Restore defaults put it back. In Classic, a button that showed another
  emoji for the same icon shows it again (Parallels' magnifying glass, the comments' speech
  bubble, the shelf's books). Help describes it in both languages, and finds Add to View and the
  image adjustments by the icons they now show, not by an eye and a gear.
- **Esc and the close button of the Settings window cancel**, as Cancel does: the Display
  settings apply as they change, and Esc or the window's close button left them changed, and
  saved for the next start (the icons, the menu, the text sizes). When Settings opens again, the
  General tab shows the settings saved, not the ones a Cancel discarded (restoring the last
  session, desktop notifications, the history's length, the startup tips).
- **For screen readers**: a button that shows its icon alone is named by its tooltip (rotate,
  fullscreen, the corner's buttons, and a button a row short of room shrinks to its icon), unless
  it has a name of its own; when such a button's label changes while it shows its icon alone
  (the compact Viewer's Trans OFF / ON), its tooltip and name change with it. A correction's
  status, which its icon alone shows in My Corrections, All Corrections and the version chooser,
  and a Community post's kind, are said in words in the tooltip and in the text read aloud, in
  either style. The List buttons and a search row's star, whose look alone says whether the page
  is in a list, say "In List" as their description while it is, and a List button moved into
  More says it in its menu entry. While editing, Edit's tooltip, and so the name of the
  Viewer's Edit shrunk to its icon, says Exit Edit, not "Enable edit mode", in both windows.
- The compact Viewer's Info button takes Info's label, not its text: when a narrow full header
  had shrunk Info to its icon, the compact one came out empty, and stayed so.
- The tool drawings moved from `web/tool_icons.py` to `shared/tool_drawings.py`, which both apps
  read; the website draws exactly what it drew. Material's outlined icons come from the font NiceGUI
  ships, copied by `scripts/extract_material_icons.py` into `shared/material_icons.py`
  (`--check` says whether it is up to date).
- Not yet: the Joins Lab, the corrections windows, the puzzle, the fullscreen image window and
  the dialogs. The search's pause button keeps its media symbols; status words and table cells
  keep their text.
- Tests: `tests/test_desktop_icons.py` (the drawings, the paint by role, scheme,
  direction and state, the side menu, the labels, the row buttons and the star, statuses and
  kinds, the corner, the image controls, Community, the Classic style, the names of icon-only
  buttons, the statuses and kinds in words, the list star's description and its More entry,
  Edit's tooltip while editing, the compact Info, a pinned post's word under a long title),
  `tests/test_saved_searches.py` (the history star's painted colours and its ☆ / ★ in both
  styles, and no "In List" on it),
  `tests/test_overflow_row.py` (a drawn icon in a row short of room, its name, and a label
  changed meanwhile), `tests/test_settings_six_tabs_qt.py` (the Icons choice, Cancel, Esc and
  the close button, the General tab after Esc and after Restore defaults),
  `tests/test_desktop_accounts_without_username_qt.py`
  (the status icons and words after the chooser is filled again, and each status in the closed
  chooser's text, in both windows, styles and languages),
  `tests/test_desktop_visual_similarity_button.py`, `tests/test_desktop_theme.py` and
  `tests/test_desktop_theme_roles_qt.py` (the joins button's ring, in the same box).
