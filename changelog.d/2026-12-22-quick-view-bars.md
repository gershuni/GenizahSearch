## [Unreleased] -- Quick View: each control beside what it acts on (web, branch `claude/quick-view-bars`)

### Changed

- **The search page's Quick View has its controls on two lines and two heads where they were in four places**
  (`web/pages/search_results.py::open_advanced_dialog`, the bars' pieces in
  `web/pages/quick_view_bars.py`, their CSS in `web/static/common.css`, `.qv-*`). Nothing was
  removed; on a wider screen nothing went behind a menu.
  - **The manuscript's row**: its name and title; Browse and Parallels Search (it was Find Parallels
    in an Actions card at the foot) and the list's star; then what is known of it (the
    bibliographies, the catalogue records, PGP, FJMS) and the joins (they were under the text), the
    joins drawn as the others. The source, the page and the result's number were chips there: the
    source is the text's head's now, the page the pager's, the result's number the green bar's.
  - **The page's line**, under it: previous, the page, next, its words, Puzzle (Add to Puzzle; it was
    in the manuscript's row, though it adds this page), and the subjects at its end (they had a line
    of their own); a subject listed twice (Piyyut, under two Hebrew names) is shown once.
  - **The text's head**, as Browse's: the version chooser (and beside it "Source:", the version the
    search found the hit in, only while the chooser names another: the same name twice read as a
    doubled label), the dictionaries' switch
    (its hint in a small row under the head, while it is on), then copy, Edit and Send comment, and
    the line numbers' button above the numbers; a narrow head wraps the line numbers' button with
    the tools, never alone at the next line's other end. The chooser, the dictionaries and Send
    comment were in a row under the text.
  - **The image's head**: its tools first, Hide image at its end (it was in the manuscript's row);
    hidden, Show image comes back at the end of the text's head, where the image was.
  - **A phone**: the shelfmark, Browse (named now, not its icon alone), the star and a ⋮ on the
    first line, the title and what is known on the second. The ⋮ holds what a wider screen has in
    sight (Parallels Search, Add to Puzzle, Hide or Show image, the joins); Edit and Send comment are
    their icons, keeping their names. The bars' buttons are 36px there and the tabs one short line
    (an icon beside its name): the text starts 100px higher on a 390x844 phone.
  - **FJMS and PGP**, opened from their buttons, come into sight: on a wide screen they are under the
    text and the image, which fill the screen, and the button seemed to do nothing.
  - The Actions card at the foot went: Browse the shelfmark, Find Parallels and Copy Text are in the
    bars, and while editing the edit bar has Copy Text (the editor's text as typed).

### Fixed

- **Quick View's full screen has one Exit**, the header's button (it reads Exit Fullscreen while on, and Esc
  presses it): a second in full screen's own bar read as two.
- **Quick View's text and image are in sight together under the bars**: the image's foot was 180 px
  under the fold of a 1440x900 screen, the image's panel a fixed 70% of the screen tall. They fill
  what the bars leave, however many lines the bars wrap to (the scroll area is a size container),
  with 4px between a card's head and its text or image (16px each, and the text 40px more under).
- **Quick View's full screen has the image's whole toolbar and its credit** (it had zoom, one turn and
  reset, and no credit): the normal layout's image card, drawn once for both
  (`open_advanced_dialog::_draw_image_card`). Its text fills its pane (it sat against the pane's far
  side), and the empty bar over its own bar went, with the space under it. On a phone the text is
  over the image, each the screen's width (side by side they were a third of it each).
- **On the English site a Hebrew text filled Quick View's text pane** (it sat against the pane's
  left, its line numbers in the middle), as on Browse.
- **On a small phone Quick View's text and image cards ran past the screen's edge** (a rule making
  every dialog's card the screen's width reached the cards inside it); the text has the width the
  dialog's margin leaves it.
