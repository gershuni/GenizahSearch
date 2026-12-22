## [Unreleased] -- The manuscript page: three bars, each control beside what it acts on (web, branch `claude/manuscript-page-toolbars`)

### Changed

- **Browse's single page has three bars where it had four** (`web/pages/browse.py`, the bars'
  pieces in `web/pages/browse_toolbars.py`, `web/pages/browse_reading.py`,
  `web/components/plain_record_link.py`). Nothing was removed and
  nothing went behind a menu on a wider screen: ten controls moved to the thing they act on.
  - **The green card** ends the shelfmark's line with the go-to box and Pick from the shelf; the
    lookup's own card above is hidden while the card has them, and comes back with what was typed
    when nothing is found. Its second line is the manuscript's labelled links (Metadata, Parallels
    Search, Ktiv, the library's pages), then its actions after a rule: a list, the Reading Desk
    (from the page's bar), copy the shelfmark, copy the link. Its last line is the place on the
    shelf, then the plain record (from the card's corner).
  - **The page's bar**: the page and its arrows, then one switch for the view (One page, All
    pages, Reading mode; on a wider screen the reading mode's button left the card); the page's own
    tools, named (Print, Comments, List), their names giving way to their icons only where the bar's
    first line has no room for them (the icon keeps the name in its tooltip); the facts about the page
    at the end (catalogue records, measurements, Visual Similarity, Joins, then Puzzle beside the
    joins), Joins and Puzzle named as the facts are. Comments and List draw their names at one size,
    Joins and Puzzle at the facts' size. At 1440px the names take the bar to two lines, the facts on
    the second.
  - **The image's head**: the image's sources and their links beside the image they choose (they
    were on the page's bar), then zoom; rotate, reset and the image adjustments; full screen and
    Hide image (was Toggle Image on the page's bar).
  - **The text's head**: the version; copy, print, Edit, Send comment; the text's size and the
    dictionaries; line numbers above the numbers, at the text's start (the pane's right for a Hebrew
    text in either language). While the image is hidden, Show image leads the head, on the image's
    side, where Hide image was. One line wherever it fits (it was two below 440px, room or not); when
    it does not fit, whole groups wrap. The head keeps its own height: shrunk inside the text's card,
    its second line had run across its border. On the English site a Hebrew text now fills its pane,
    its numbers at the pane's edge (they stood in the middle of the pane).
  - A row too narrow for its controls wraps whole groups, never a single icon onto a line of its
    own: the card's actions, the image's three groups and the text's head (version and reading
    tools on one line, the actions on the next) each keep together. A narrow card shows Pick from
    the shelf as its icon, its name in its tooltip.
  - On a phone: the lookup's card stays, the card keeps its shelfmark, copy, share, reading mode
    and ⋮, which now also has Add to Reading Desk and Joined Fragments. The card is two lines where
    it was three (⋮ stood alone between previous and next): the shelfmark, its tools and ⋮, then
    previous, the title and next; a long shelfmark is cut with "...". The page's bar is two lines
    where it was three, with no ⋮ of its own: the pager and One page / All pages, then the page's
    comments, its list and the puzzle, in sight, with the catalogue records, measurements and Visual
    Similarity after them (in English, whose names are longer, the last of these can take a third
    line). The page's name is out of sight there (its box shows the page), still read out. The
    image's sources sit above its tools in the image's head, which has Hide image too; Show image
    leads the text's head, and a page without a text has Show image and its print menu on the page's
    bar. On a phone at 390px the image starts about 56px higher than before in Hebrew.
- The comments and joins buttons take a name (`web/components/notes_display.py`,
  `web/components/joins_panel.py`, `label=`), shown on the page's bar.
- New strings: "Go to shelfmark", "Print" (`shared/genizah_translations.py`).
