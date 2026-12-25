## [Unreleased] -- Browse by Identification: selecting, coming back from Browse, and more to do on each manuscript (web, branch `claude/web-browse-list-actions`)

### Added

- **One press marks a manuscript and brings up the bar of what can be done with it**: Browse, search in it,
  Add to List, the Puzzle, Excel. The arrow keys move the mark, Enter or a double click opens the window,
  Space selects (`web/pages/catalog_rows.py::TICKS_JS`). On a touch screen one press opens it, as before.
- **What is selected can be seen and cleared.** "12 selected" opens the shelfmarks with their titles, each under the list
  it was selected in, to unselect one, a list or all (`web/pages/catalog_selection.py`). The selection stays
  through other lists, Browse and a reload.
- **The box over the list selects the whole list**, not only the page shown (`FjmsService.get_browse_sys_ids`).
- **Search in them**: the search page, finding only in the shelfmarks selected (`/search?chosen=`).
- **Browse has the bar it has after a search**, with what the list is of, the previous and the next
  manuscript of it, and **Back to the list**, which returns to the manuscript read
  (`web/components/results_trail.py`, source `catalog`).
- **Export to Excel asks for the file's name**, suggested by what is selected, and the file has more: the
  description, the beginning of the text, the pages, what each one has, links, the bibliography on a sheet
  of its own and where each was selected (`web/export_service.py::manuscripts_excel`).
- **Catalog and Bibliography on each manuscript**, with how many records and entries it has, in all three
  looks of the list (`web/pages/catalog_rows.py::COUNTED`; `FjmsService.get_bibliography_counts`). A press
  opens the same windows as in Browse.
- **A right click on a manuscript opens a menu** (`web/pages/catalog_row_menu.py`): Quick View, Browse,
  catalogue, bibliography, select, Add to List, the Puzzle, Joins Lab, a comment, Ktiv, and its link and
  shelfmark to copy.
- **The Images look has the row's buttons too**: the eye, Browse and Add to List.
- **The window's header says what the list is of** ("Domain: Polemics, Library: The National Library of
  Russia"), with the place in it (`web/pages/catalog_filters.py::list_title`), and how many are selected,
  which opens what they are and what can be done with them.

### Changed

- **The filters stay at the top of the screen** as the list scrolls, and so does the bar of what is selected.
- **The pictures of the manuscripts around this one are at the top of the window**, on the header's
  ground, the selected ones marked. At the foot they read as the pages of the manuscript shown.
- **A button in the window gives the manuscript more room**: it puts away those pictures and all of the
  manuscript's bars but one line, its name, Browse and the pages (`.cat-less` in `web/static/common.css`).
- **The start page's pictures are files of the site** (`shared/subject_pictures/`, written by
  `scripts/build_subject_pictures.py`): they show at once, whatever the libraries' servers do, and are
  credited under the tiles.
- **An address in an Excel file opens with a press**: this page's file, Computed Identifications' and the
  Joins Lab's (`web/export_service.py::link_cell`), as in the search results' file.
- **A manuscript opens on the image its picture in the list shows** (`web/pages/catalog_window.py::opens_on`):
  for a microfilm of the National Library of Russia, its middle image and not the START target.
- **"Side by side" is now Browse for one manuscript and Reading Desk for several.** Browse has the book
  icon it has in the search results; the shelf is the shelfmark picker's.
- **The Puzzle takes up to 15 shelfmarks at once** (`shared/shelfmark_tree_limits.py::PUZZLE_AT_ONCE`), and
  says so when more are selected.
- **The page opens where the reader left it**: after a visit to any other page, the same tab has its list
  again, at the same place on the screen (`web/pages/catalog_start.py::RESUME_HEAD`,
  `web/pages/catalog_rows.py`). The opening page is for a new tab, **Start over** beside the title, the
  menu pressed on the page itself, and the browser's Back.
- **The list stays where it is** when the first manuscript is selected and the bar opens over it.
