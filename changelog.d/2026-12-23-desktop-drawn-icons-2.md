## [Unreleased] -- Desktop: the website's icons in the Joins Lab, the community windows, the puzzle and the rest of the program (desktop, branch `claude/desk-icons-2`)

- **What draws icons now** (Settings > Display > Icons: *Classic* still shows the emoji each one
  had, except where words alone replaced a mark, listed below):
  - **The Joins Lab**: the query rows' info, options and remove buttons; the cards' actions and
    their right-click menu; the Visual Similarity toggle, Export and the bulk bar; the anchor's
    image controls and actions; the known joins and their rows; the Compare window.
  - **The community windows**: discoveries, comments, corrections, votes, pins, private notes,
    the author's name, replies, hide and show, edit and delete, and the joins window.
  - **The Fragment Puzzle's toolbar.** Publish is the website's arrow to a line, still on a
    green button once the join is published.
  - **The fullscreen image window** and the Reading Desk's image controls (rotate, reset, move,
    close), the brightness and contrast sliders' signs, the shelf picker's image controls, and
    its rows' signs: an amber document for a scholarly transcription and a link for joins, as on
    the website, readable on a chosen row.
  - **Search and Parallels Search**: pause, pausing and resume; in the Parallels tree, the link
    of a match across paragraphs and the blue tag of a marked word, and the open book of a
    manuscript's part, now beside the words and not inside them.
  - **Community's** refresh buttons and the lists' messages (sign in, offline, an error), and
    the buttons of the text filter, the compound search and Go to.
- **A candidate's badge in the Joins Lab** is one icon, amber as on the website, at the end of
  the shelfmark on the card, in the table and in Compare: an anchor for the anchor itself, two
  arrows for a candidate found by its other side and, for a visual look-alike, the Visual
  Similarity icon in place of an eye, which is View everywhere else. Its tooltip says which; the
  first two are also said in a word, but for the table, whose narrow column cut it. The three
  places take it from one rule; the card had a copy of its own.
- **Parallels Search's main results and the flat list show the score's marks.** A match across
  paragraphs, a marked word beside the match and a condition's page said so only in the Filtered
  and Excluded groups: the rows loaded in batches wrote the bare score.
- **The Joins Lab's cards and the comment and discovery lists' items** have one border, their own;
  the same border was drawn round every label inside them. A card's action buttons stand together,
  as the marks above them do; a wide card spread them over its width.
- **For screen readers**: a sign beside words is named by what it says (Pinned, Private,
  Responses, Community Rating), and every icon-only button in the puzzle, the fullscreen window
  and the Joins Lab has a name.
- **A crash as the program closes** (`desktop/qthread_exit.py::destroy_windows_at_exit`). PyQt
  destroys the windows while it walks its own table of objects, and the table can grow under it:
  the process then ends with an access violation. Whether it does turns on how many objects are
  alive; the new icons brought one test file to that point. The windows are now destroyed just
  before that step, in the program and in the tests.
- **What stays text**: page and result arrows, the triage marks (✓ ? ✗), the variant levels, zoom's
  - and +, table cells' ✓, and the reports, which are text files. The bibliography's headings, the
  printed mark and "Translating..." lost their symbol and keep their words.
- Help names these buttons in words, in both languages, where it showed the old symbol.
- `desktop/widgets/icons.py::IconLabel` is a label that begins with a drawn icon, in the text's own
  height and colour, in either direction and either style.
- Tests: `tests/test_kept_qthreads_exit_cleanly.py` (PyQt's crash made to happen, and gone with the
  windows destroyed first), `tests/test_desktop_icons.py` (no symbol left in any string of the desktop's code but a
  short list, the icon label's place, colour, name and Classic emoji, the fullscreen window, the
  puzzle's toolbar, the Joins Lab's buttons and badge, a discovery's hide button, a card's border),
  `tests/test_comp_flat_markers_and_xlsx_columns.py` (the marks on rows loaded in batches),
  `tests/test_join_workbench_vs.py` (the badge's order, icon and words, and its three places),
  `tests/test_pause_resume_ui.py`, `tests/test_passage_cues_desktop.py`,
  `tests/test_community_tab_off_ui_thread.py`, `tests/test_shelf_picker_desktop_round4.py`,
  `tests/test_join_workbench_compare_details_qt.py`, `tests/test_join_workbench_rotate.py` and
  `tests/test_desktop_accounts_without_username_qt.py` (the icons where the symbols were).
