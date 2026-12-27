## [Unreleased] -- Desktop: Browse by Identification with images, a page to start from, and selecting (desktop, branch `claude/desktop-browse-next`)

As the website's page of the same name.

### Added

- **A page to start from** (`desktop/catalog_start.py`, new): with nothing chosen, the tab shows twelve
  subjects, each with a piece of a manuscript of its kind, and six kinds of out-of-the-ordinary
  manuscripts, all with how many there are; the whole list; and the way back to the last one. It opened
  with the whole catalogue as a table. The last list is not kept where recent searches are turned off.
  The twelve pictures come with the program (`shared/subject_pictures/`, written by
  `scripts/build_subject_pictures.py`): they are there at once, and with no network.
- **Three ways to see the list** (`desktop/catalog_list.py`, new): Image and text (a picture, what the
  manuscript is, the first words of its text), Images in four sizes, and the table. The choice is kept.
- **Selecting** (`desktop/catalog_chosen.py`, new): a box on every manuscript and one that takes the whole
  list, on all its pages, up to 60,000. The selection stays through pages, views and filters. Over the
  list is then what to do with it: together in the Reading Desk (one already open is asked about), one by
  one in the Manuscript Viewer, to a list, to the Puzzle (up to 15 at once), or an Excel file; one alone
  is opened in Browse or in the viewer. What cannot take as many is off and says how many it takes.
- **What is selected**: the number, over the list, on the page to start from and in the viewer, opens the
  shelfmarks, with their titles, under the list each was selected in, to be taken out one by one, a list at a time or all.
- **The best text there is, and whose it is** (`shared/best_text.py`, new): the first words beside each
  manuscript, and the beginning of its text in the Excel file, are of the text its page opens on: a PGP
  or FGP edition, else MiDRASH-Dicta, else MiDRASH-v0.8. The name stands at the end of the line. The
  details in Pick from the shelf show the same text with the same credit; they had MiDRASH-v0.8 only.
- **The Excel file** (`desktop/catalog_excel.py`, new) has each one's description, the beginning of its
  text and its source ("PGP edition (S. D. Goitein)"), its pages, records and publications, the list it
  was selected in and a link that opens it; its name is asked for, and the one offered says what is in it. It is built in the background, says how far it is
  and can be cancelled.
- **What is done with one manuscript**: beside each are the eye, the book and the star, and Catalog and
  Bibliography with their numbers (`shared/fjms_service.py::get_bibliography_counts`, new); a double
  click opens it; a right click gives all of it by name, with the Puzzle, joins, the community's
  corrections and comments, Ktiv and the website. A click makes a manuscript the current one, with a line
  around it: over the list are then its shelfmark and the same buttons as for one that is selected, and
  the keys act on it.
- **The Manuscript Viewer goes through the whole list** (`desktop/catalog_window.py`, new): a band at its
  top says what the list is of ("Domain: Polemics, Library: The National Library of Russia") and the
  place in it ("4 of 25,158 shelfmarks"), has a box that selects the manuscript, and shows the ones around
  it, which can be hidden; the arrows go on past the page's fifty. A manuscript opens on the image its picture shows, such as
  a microfilm's middle one, and not on its first.

### Changed

- "Search in these results" and "Parallel search in these results" are Search in these and Parallels in
  these, on the line with the number.
- Ctrl+R lands in the view shown, and A+ and A- change its text.
- **The Manuscript Viewer's toolbars** fold with Hide the toolbars, a button with its name that is always in
  sight; it was a small unnamed arrow, which a narrow window put under More.
- **The address of a manuscript in a Word export** is a link; it was plain text.

### Fixed

- In the Search tab and in Parallels Search, the X of a subject, an author or a work that came with
  "Search in these" did nothing: it is taken away now, and the status bar says that the results follow at
  the next search. The chip says the author's or the work's name; it said a number.
