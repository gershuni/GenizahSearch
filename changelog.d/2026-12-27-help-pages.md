## [Unreleased] -- Help in pages, one text for both apps (web + desktop, branch `claude/help-pages`)

### Changed

- **Help on the website is a page for each topic** instead of one long page: `/help` lists the topics with their sections
  and has a box that finds words in all of them, `/help/<topic>` is a topic with its contents beside it, and `/help/all`
  has everything on one page, to print or to read through. Links to the old page's sections still lead to them.
- **The texts are rewritten, in both languages and both apps:** shorter, by what one wants to do, without what only
  the program's makers need. The names of buttons are those on the screen.
- **The header's Help opens at the page one is on**, the tools' titles have a "?" to their topic, and the card of keys
  (**?**) links to Help for the page.
- **One source, `shared/help/*.md`** (`shared/help_source.py`): the website draws its pages from it, and
  `scripts/build_help.py` writes the desktop's `Help.html`. What only one app has, and what waits for a switch, is marked in the
  text itself. `tests/test_help_source.py` holds the two languages to the same parts, every link and every "?" to a section
  that is there, and `Help.html` to its source.
- **Eight pictures of the screen in Help, in each app and each language**: the image's tools with their names, a line measured,
  a word laid over a gap, the results of the Joins Lab, two leaves at one scale, the Puzzle with its lines drawn on, the
  results of a search and of Parallels Search. A press opens one larger. `scripts/build_help_pictures.py` (the website) and
  `scripts/build_help_pictures_desktop.py` take them from the running programs, to be taken again when a screen changes. They
  show the Katz Center's photographs alone, which the University of Pennsylvania Libraries say are free of copyright.
