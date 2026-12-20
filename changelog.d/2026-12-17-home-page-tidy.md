## [Unreleased] -- The home page offers each tool once (web, branch `claude/lucid-ride-gvsmuj`)

The home page offered every destination up to four times: a cloud of chips, a rotating
carousel, a grid of gradient cards and a row of cards that repeated the side menu, with the
search box as one item among them. It now leads with the search box and the corpus in numbers
under it, answers a visitor who has no query in two boxes, and shows the tools as six cards and
a row under them for the side menu's other tools.

### Changed

- **The search box leads, and the block around it has one axis.** Everything in it is centred.
  Over the box: the title, what the site holds, and the caveat about computer-read text (its
  place before this change). Nothing is under the box (`web/pages/home.py::HOME_STYLES`). The
  title's own rule outranks the site-wide right alignment of Hebrew headings, so the Hebrew
  title is on that axis too. The block's ground is the Start page's (`web/pages/start.py`,
  `.start-hero`): a soft light from the corner over the theme's two surfaces, its rounding and
  its shadow, so the two pages open alike. It is theme variables only: the three themes follow,
  and the page still loads no image.
- **The link to MiDRASH's search of full manuscripts is a line under the tools.** It was a line
  of its own under the search box, the page's strongest place after the box itself, for a
  search that is another site's. It now follows the cards of the site's tools and says whose
  site it is first: "On MiDRASH's site: Search full manuscripts from Paris, the Vatican
  and Oxford" (`web/components/midrash_link.py::home_line`). The X that hides the notes and
  the Settings switch are unchanged; the switch's line now names the home page too. The search
  page and Parallels Search keep their notes where they were.
- **The Search button says what the box searches.** It reads "Search the text": a first-time
  visitor types a title or an author into the box, which are in the catalogue records and not
  in the manuscripts' text. Beside it, as two quiet buttons, are the other ways to a manuscript:
  "Pick from the shelf" and "Search the catalogue", which sends what is in the box (or nothing)
  to the search page in its Catalog mode (`web/home_query.py::catalogue_search_target`) and is
  drawn only where that search is served. In a row too short for them they go under the box,
  which keeps room for its placeholder.
- **Two boxes for a visitor with no query.** "What's on this website?" leads to the Start page
  and then to the video tour; "What is the Cairo Genizah?" leads to the About page and then to
  the page's own questions. Each is a heading and two links, the main one first and bold: a
  link, not a filled button, so the Search button is the page's one filled action. Start here
  was a filled pill inside the search block, and the About page was reached from the caveat's
  "Learn more" alone. Clicks on the About link are counted as the Start here link's are
  (`welcome_action_clicked`, `home_about`).
- **Six cards.** Text Search, Catalogue Search and Browse by Shelfmark (the three ways to a
  manuscript: its text, its catalogue record, its shelf), then Browse by Identification,
  Parallels Search and AI tools; three and three, else two to a row, else one under another.
  Each card's icon stands beside its name and line, so a card is as tall as its text. Text
  Search now says it searches the manuscripts' transcriptions, and Catalogue Search beside it
  the titles and descriptions in the catalogue records: the difference a first-time visitor
  misses. Under its line Text Search offers the search's three main modes, Exact · Variants ·
  Advanced, each opening the search page in that mode (`web/pages/home.py::SEARCH_MODE_LINKS`);
  its name still opens the search page as it was. Browse by Identification says it lists
  manuscripts by domain, author or work.
  Catalogue Search opens the search page in its Catalog mode and is drawn where that search is
  served, as the quiet button in the hero is. AI tools was a strip of its own over the tools; as
  a card it keeps what the strip had (`web/pages/ai_tools.py::home_card`): the launch
  announcement while one runs, and each assistant's listing as a small link that opens in a new
  tab. Each card is a link the browser follows itself (new tab, keyboard, the context menu).
- **More tools: the side menu's other tools in one row.** Joins Lab, Computed Identifications,
  the Genizah Atlas, Fragment Puzzle, Community and My Lists, a link each with the menu's icon,
  in the menu's order and on its gates (`web/pages/home.py::_more_tools`): Computed
  Identifications and the Atlas only while their routes are served (the flag and the loaded
  data), never on the bare flag. The row runs the width of the cards, its name first and the
  links after it; in a narrow column the links go under the name. They were once a line of bare
  names under the cards, which read as the menu twice and went; a row with each tool's icon
  offers them where a visitor chooses a tool.
- **The corpus in numbers, under the search box.** The five headline figures (manuscripts,
  images, automatic and scholarly transcriptions, catalogue entries) are the hero's last line,
  large, divided by hairlines: they say what the box searches. They were five cards above the
  tools, then a quiet line under them. The figures grow with the hero's width, so the five keep
  one line down to a narrow window beside the side menu; on a phone, two to a line.
- **Data Sources, About and the questions share one look.** The three reference sections were
  three boxes in three text styles; they are now one quiet style in the interface font, the
  sources in two columns and About beside the questions on a wide screen. Their text is
  unchanged.
- **Recent Activity** is drawn only for a signed-in reader who has recent items; an anonymous
  visitor no longer sees an empty box.

### Removed

- The chip cloud (with its Regex chip: Regex is a choice inside Advanced on the search page),
  the carousel and its illustration, the Lists / Lab Settings / Help Center cards (all three
  are in the side menu) and the System Status box (Settings shows it to admins).
- The home page's earlier entries for Browse by Identification and the six tools in More tools,
  and the five descriptions only those entries used (`shared/genizah_translations.py`); Browse
  by Identification is a card again, with a line of its own.
- The home page loads nothing from Wikimedia Commons any more; the privacy page says so
  (`web/legal/privacy.html`).

### Tests

- `tests/render_smoke/test_home_teaser_render_smoke.py::test_each_tool_is_offered_once_on_the_home_page`
  fails when a second way to one of the tools appears on the page. In the same file: More tools
  lists exactly the side menu's other tools, in its order, with the gated tools on and off and
  the puzzle's switch on and off; the page links to Computed Identifications and the Atlas only
  in More tools and only while their predicates hold (flag off; flag on and the asset missing;
  both ready), in both languages; Text Search's three modes, in order, by the search page's own
  mode names, in both languages; the numbers are one line, the hero's last; the hero guard
  checks that nothing sits beside the title; the two boxes and their four links; "Search the
  catalogue" and the Catalogue Search card drawn only where that search is served.
  `tests/render_smoke/test_atlas_four_surface.py` checks the same of the Atlas as its fourth
  surface.
- `tests/test_home_query_routing.py`: the catalogue button's address (an empty box, text kept
  intact, a shelfmark not sent to Browse, its own sign dropped).
- `tests/test_start_shell.py` pins the Start here link as the first box's main link, no longer
  a filled pill, the rule that centres the Hebrew title, and that the search block's ground is
  the Start page's (the same declarations, no image, no literal colour); `tests/render_smoke/test_ai_listings_render.py` reads the announcement from
  the AI tools card.
