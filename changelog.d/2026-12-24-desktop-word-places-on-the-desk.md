## [Unreleased] -- Desktop: a word's place on the image on the Reading Desk and in All pages (desktop, branch `claude/word-places-desk`)

On for whoever has the word places file, unless `WORD_POSITIONS_ENABLED` turns it off.

- **The Reading Desk** ("One at a time" and "All images") **and All pages** mark a word's place on its
  own page's image, and a place's word in the text, as Browse does for one page. The same switch, beside
  the line numbers, serves them. A click brings the other side to the place, and the side clicked on
  stays where it is. The arrow keys walk from one page's words into the next one's.
- **The switch says what it is, "Words on image"**: it was an icon alone, and off, nothing told that there was
  something to turn on. New string: "Words on image".
- **A text drawn again is not looked up again.** Browse and the desk draw the same text more than once as a
  page opens, and each drawing asked anew, a second or two each while the program starts.
- **`desktop/word_places.py::WordPlaces` holds any number of texts and image views** (`show_texts`); in Browse, one of
  each (`show`). `desktop/word_places_views.py` (new) says what each text and image of the two views is. A
  text is looked up once a page of it has its image, all of them by one worker, and no lookup is
  started where the position file is not there (`shared/word_positions_service.py::file_is_here`).
- **An edition of a whole fragment, or of a PGP document, is cut where it says its pages begin, and each part
  goes to the page whose words it has** (`word_places.find_places`): the words say it better than the
  edition's own page numbers. Of the 1,251 times a part of a PGP edition was accepted on a page, 67 were on
  another page than its number says, and in most of those the number was wrong. None of 1,711 texts was
  accepted on a page of an unrelated manuscript. Compared with what Browse finds page by page: 334 of 410 PGP
  editions have places, against 322; of 1,944 FGP ones, the same 1,892.
- Nothing is marked in the puzzle images, in a translation, on the desk for a manuscript of several volumes
  (its image list does not say which volume it is of), or on an image that stands in for one that did not load.

Tests: `tests/test_word_places_views_qt.py` (which page a text is on; the two views in the real Browse tab).
