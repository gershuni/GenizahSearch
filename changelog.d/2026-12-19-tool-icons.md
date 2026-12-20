## [Unreleased] -- The site's tools have icons of their own (web, branch `claude/lucid-ride-gvsmuj`)

### Changed

- **The side menu and the home page's tool cards use icons drawn for the site**
  (`web/tool_icons.py`), where Material's stock glyphs said little about the tool: an open book
  stood for Browse by Shelfmark and for the site itself, two arrows for Parallels Search, a Venn
  diagram for Joins Lab, a light bulb for Community, a robot for AI tools.
  - Text Search: a lens over two lines of words. Browse by Shelfmark: volumes on a shelf, their
    classmark labels. Parallels Search: one page in two columns, line answering line. Browse by
    Identification: a title tag; Computed Identifications: the tag with a spark. Joins Lab: two
    pieces of one leaf and the tear between them. The Genizah Atlas: three leaves and their ties.
    Fragment Puzzle: a puzzle piece. Community: a speech bubble. My Lists: a list with a star.
    AI tools: a sparkle, the sign the assistants themselves use, in the menu and on its card.
    On the home page, Catalogue Search: a card-catalogue drawer with a card standing in it; More
    tools: three squares and a plus.
  - One grid and one line weight (24 units, lines 2 wide), drawn in the text's colour, so they
    follow the three themes. The menu's other rows (Home, Start Here, About, Help, Download,
    Settings, Keyboard shortcuts) take Material's outlined icons, the same weight.
  - Only these places: the same Material names stand for other things on buttons elsewhere, and
    those are unchanged.
- **The header's mark is the fragment of the app icon**, cut from its blue mount: a written
  leaf in its own colours, 28px, the height of the site's name beside it, in every theme
  (`web/static/genizah-fragment-mark.png`, `web/tool_icons.py::SITE_MARK`). It replaces the open
  book. No drawing at that size looked like a Genizah fragment rather than a page of notes. Its
  address carries the picture's hash, so browsers keep it.
- Tests: `tests/test_tool_icons.py` (each icon is a drawing the bundled Quasar draws, inside the
  grid, curves included, and used by its tool; the mark's picture, its address and its size);
  the sidebar render test checks every row's icon, the cards and the mark.
