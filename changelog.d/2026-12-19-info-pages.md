## [Unreleased] -- About, Download and Accessibility in the site's look; About's tools rewritten (web, branch `claude/lucid-ride-gvsmuj`)

The three information pages were each in a style of their own (a photograph under a dark banner,
a purple disc, cards with green headings, emoji for icons) while the home and Start pages moved to
the site's present one. They now share one look (`web/components/info_page.py`), and the About
page's list of tools says what the site has today.

### Changed

- **One look for the information pages.** The top block is the Start page's ground (a soft light
  from the corner over the theme's two surfaces, its rounding and its shadow) with the page's one
  heading and its lead; section headings are the home page's; running text is in the interface
  font at a reading width; a note a reader should not miss is on the home page's two boxes' tint;
  figures are the home page's corpus numbers. Theme variables only, so the three themes follow.
- **About: what you can do here, rewritten.** Every tool of the side menu, by what a reader wants
  to do (find a text, read a manuscript, join and identify, keep and share, beyond this website),
  under the menu's names and with its drawn icons, each as the home page's card
  (`web/components/tool_card.py`, the home page's six too) and each on the gate the menu draws
  it on: Computed Identifications and the Atlas on their routes' predicates, Fragment Puzzle on
  its switch, Catalogue Search where the catalogue search is served
  (`web/pages/about.py::about_tool_groups`). New in the list: Catalogue Search, Fragment Puzzle,
  Community, My Lists, AI tools (its own page; "Public API & AI Tools" led to the Help page's API
  section) and the desktop app. Renamed as the menu names them: "Parallels" is Parallels Search,
  "Browse Manuscripts" Browse by Shelfmark. Gone: the emoji, and the three buttons under the
  cards (the cards are the links; "Open a random fragment" stays, as a quiet button).
- **About: the top block.** The title and the story's first sentence are on the site's ground,
  with the way to the Start page under them; the photograph under a dark banner went, and with it
  the page's one image from another site (Wikimedia Commons). The privacy page no longer names
  Wikimedia (`web/legal/privacy.html`, dated 19 December 2026).
- **About: the story, its figure and its notes** keep their words. The two notes (cite MiDRASH;
  the transcriptions are a machine's) are notes in the site's tint. The citation note no longer
  says the citation is "at the bottom of the screen", where a footer once was: it names the "How
  to cite" button.
- **Download** keeps its words in the same look: the download in the top block, then why, what
  it needs and the steps; the purple disc and the grey boxes went. One line is new: the desktop
  app also searches your own files (My Library).
- **Accessibility**: the statement's words are unchanged; its cards with green headings are
  sections, and the contact is a note.

### Tests

- `tests/test_info_pages.py`: the top block is the Start page's ground; the look is theme
  variables only; each page is drawn in it, with none of the old looks; the About page's tools
  are the home page's card; About lists each gated tool exactly while its gate holds.
- `tests/render_smoke/test_info_pages_render_smoke.py`: each page draws one `h1`, in its top
  block, in both languages; the About page lists every tool the side menu lists, in every state
  of the gated tools and the puzzle's switch.
- `tests/render_smoke/test_start_render_smoke.py`, `tests/test_about_page_images.py`,
  `tests/test_site_privacy_page.py` and `tests/test_start_shell.py` follow the new page: the
  tools as cards, one image and none from another site, the disclosure gone with the image, the
  API linked once.
- `tests/test_small_layout_faults.py`: the Atlas title is measured against the information
  pages' title, now 1.875rem bold (text-3xl's 30 px), as Download's was.
- `tests/test_home_mode_chips.py` pins the Text Search card's three mode links (Exact, Variants,
  Advanced, by the search page's own names, and no Regex). It still asserted that the home page
  names no mode, and failed from the commit that added the links on this branch.
