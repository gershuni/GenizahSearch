## [Unreleased] -- Five small fixes and two clearer home-page labels from the usability review (web + desktop, branch `claude/v12-usability-fixes`)

- **Desktop: PGP Tags keeps the mode list.** Row 1 holds the list inside its "?" box
  (`desktop/option_help.py::wrap`), so hiding every widget that was not the list hid the box and
  the list with it, and PGP Tags could not be left. Row 1 now keeps the widget that is the list or
  contains it, and shows again exactly what it hid (`desktop/search_row1.py::show_for_tags`, moved
  out of `GenizahGUI`).
- **Desktop: the Search tab's "?" opens Help at Search**, the section F1 opens from that tab
  (`_SECTION_HELP`), instead of at Help's top.
- **Web: About's two API links** point to `/help#help-api` (they pointed to `/help#api`, which
  does not exist).
- **Web: Search with an empty box** now says "Type words to search" and puts the cursor in the
  box; in PGP Tags with no tag chosen it says "Choose a tag to search" at the tag list. Both had
  done nothing. The form opens first, so this also works from the collapsed search strip. Hebrew
  included.
- **Web: Parallels in Letter-level** no longer shows the chunk method's line "Every chunk of the
  text, regardless of paragraph breaks." (on opening, or after switching back from Chunk).
- **Web home: the Responsa chip** reads "Advanced Search (Responsa style)" (was "Join Search",
  which in English named the Joins Lab), and **the Regex chip** reads "Regex Search" (was
  "Advanced Search").
- Tests: `tests/test_new_feature_marks.py` (row 1 built with the real `wrap`, in the `gui` job),
  `tests/test_quick_open.py`, `tests/test_start_shell.py`, `tests/test_search_empty_box.py` (page built: collapse, Search, for words and for a tag),
  `tests/test_parallels_page_passage_controls.py` (page built: open, to Chunk, back),
  `tests/test_home_mode_chips.py`.
