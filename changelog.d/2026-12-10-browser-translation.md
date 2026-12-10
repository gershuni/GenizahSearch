## [Unreleased] -- Browser translation: the language switch names the other language, and the texts stay as written (web, branch `claude/eager-hypatia-h3z3ej`)

A session recording showed a visitor reading the English site through their browser's Hebrew
translation: the header's switch to the site's own Hebrew read "עב" among translated words, and the
query in the "no results" sentence was moved out of place.

- **The language switch** names the other language in that language: "עברית" on the English pages,
  "English" on the Hebrew ones (it read "עב" / "EN"), with a tooltip in that language too. Both carry
  `translate="no"` and their own `lang`, so a translated page still shows the way to the site's own
  Hebrew (`web/language_address.py::LANGUAGE_SWITCH`, `web/main.py`). Measured from 320px to 1280px in
  both languages: the header neither overflows nor overlaps.
- **A page Chrome translates into Hebrew opens in the site's own Hebrew.** On an English page a
  script watches for Chrome's translation (`translated-rtl` with a Hebrew `lang` on `<html>`; an
  Arabic or Persian translation is left alone) and presses the header's switch, so the visitor's
  choice is saved and the next page opens in Hebrew without a reload. With no answer within five
  seconds it opens the page's Hebrew address itself
  (`web/language_address.py::translated_hebrew_redirect_js`).
- **Text a reader must see as written** carries `translate="no"` (`web/verbatim.py`), and the
  interface around it stays translatable: the transcription on Browse, Quick View, the reading desk,
  the whole-document dialog and the plain `/manuscript/<id>/text` pages; search snippets and the
  expanded text; shelfmarks (search results, Quick View, the Browse heading, metadata, fragment list,
  print masthead, Parallels, the plain pages); the dictionaries' headwords, forms, quotations,
  locators and Lane's readings; Parallels' source and manuscript excerpts; the computed
  identifications' excerpts; and the query in the "no results" sentence, the sentence itself still
  translated. A translation of a manuscript (an edition's English), a catalogue record, a title and
  the dictionaries' glosses and definitions stay translatable.
