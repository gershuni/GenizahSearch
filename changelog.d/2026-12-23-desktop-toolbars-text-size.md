## [Unreleased] -- Desktop: the Search and Browse toolbars follow the text size (desktop, branch `claude/d5-toolbars`)

### Changed

- **The Search tab's small print follows the text size** (`genizah_app.py::create_search_tab`): the
  refine badge and its Cancel, the variants' value and estimate, the domain and exclusion notes,
  Search within the results, the My Library note, the filters' count, the placeholder over the
  results and Back to previous step kept 10, 11, 12 or 16 px in their stylesheets whatever
  Settings > Display > Text size said. Their sizes are offsets from the program's size now
  (`theme.follow_text_size`), and Gap's, the variants' fixed widths and the PGP tag list's grow
  with the text, as Exclude words' greatest width does (`desktop/widgets::grow_with_text`).
- **So does Browse's** (`create_browse_tab`): the record line, the place on the shelf, the folio,
  the page count and the My Library note kept 11 or 12 px, the note under a record's name 11 px
  (`desktop/browse_toolbar.py::note_span`), and FL and the Reading Desk's shelfmark box fixed
  widths. The page and volume lists, which kept 100 and 170 px, are as wide as their rows
  (`desktop/browse_toolbar.py::page_list`, `VolumeList`): the row over the text holds them at any
  width, and their old widths grown with the text would have made it 1,163 px at the largest size,
  in a text pane of some 800 px beside the image.

### Fixed

- **Four places that still needed a wider window at the largest text size** (a 225% Windows font
  and Largest), found after the text size first shipped:
  - **Browse's volume list** stayed 170 px, so "כרך 1 (253 pages)" was cut: it is as wide as its
    rows where the row over the text has room, and where it has not (the image shown at that size)
    it shows the volume's name without its page count ("כרך 1"), the whole row in its tooltip
    (`desktop/browse_toolbar.py::VolumeList`, `show_volumes`).
  - **Search's status line** after an Advanced search ("Showing 133 of 133 results, in 113
    shelfmarks (searching 42 expanded terms)") made the tab wider than a window 1,024 px wide: it
    is shortened with an ellipsis where the row is narrower, whole in its tooltip.
  - **A long tag** in My Lists' item details took most of the window: it is shortened the same way.
  - **My Lists where the shelf tree is installed**: "Add from the shelf" made the tab wider than a
    window 800 px wide; its label is shortened where its row is narrower, whole in its tooltip
    (`desktop/widgets/shelf_pick_button.py`).
- **What the text size first reached in these toolbars, made to fit as well:**
  - **Browse's record line** wraps at its words: a catalogue title of 100 letters on one line made
    the tab some 1,500 px wide (`desktop/browse_toolbar.py::record_line`). An Oxford part's note
    in it is drawn again when the text size changes, not at the next record.
  - **The place on the shelf** (library, collection, volume, position) wraps the same way: the
    longest, a Lewis-Gibson volume's, made the tab some 1,400 px wide.
  - **Search's exclusion summary** with a long file or list name is shortened where its row is
    narrower, whole in its tooltip.
  - **The Variants row** wraps its controls where the row is narrower (English at the largest
    size needed some 860 px), and **PGP Tags' list** takes its width where the row has room and
    less where it has not, so both fit beside the side menu in a window 800 px wide
    (`desktop/widgets/flow_layout.py`, `desktop/widgets::CappedCombo`).
  - **Focus Search's count** of the shelfmarks its filters leave, drawn again as the filters
    change, kept 11 px: it follows the text size.
