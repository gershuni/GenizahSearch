## [Unreleased] -- Desktop: a calmer Browse, four lines over the text instead of eight (desktop, branch `claude/browse-bars`)

### Changed

- **Browse by Shelfmark puts each control beside what it acts on** (`desktop/browse_bars.py`, new),
  none of them in a menu. In a window 1,280 px wide the text and the image begin 190 px from the
  top, where the text began at 279:
  - **The manuscript's card**: its shelfmark between the arrows to its neighbours on the shelf, its
    library and system number, its title and its place on the shelf; Info, Parallels, "Open in:" and
    the other sites, lists, Add to View, Save, the link and Translations (Add to View and
    Translations were icons without words).
  - **One Go to box** takes a shelfmark, a system number or an FL number, in place of three.
  - **The page bar**: the page, Page / All pages, Cite, Print; then what is known about the manuscript
    (catalogue records, bibliography, measurements, visual similarity, joins), each shown only when
    there is some, with its number. Thin lines part the page's controls from what is known, and that
    from the joins.
  - **Over the text**: its version, Edit, the comments, Find and the letters' size. The **#** button is
    over the line numbers, on the right in both languages. "Find:" stands outside its box.
  - **Over the image**: one bar with its source, zoom, rotation, the sliders and Hide Image.
- **The arrows to the next page and the next manuscript** are the website's, larger than the marks
  they replace; zoom in and out are magnifiers, in the Manuscript Viewer too.
- **Buttons there have no frame** until the mouse is on them (`theme.FLAT_ROLE`); one that is on
  keeps the green look of the toggles. A narrow window wraps whole groups onto another line.
- **The image's sliders are closed at first** in the Manuscript Viewer too, on every screen, and hold
  the rotation by any angle.
- The image has two fifths of the width when a manuscript opens.

- **All pages has the images** (`desktop/all_pages.py`, new), as on the website: every page's image
  beside its text, with its own zoom, rotation and sliders and its credit under it. Scroll either
  side and the other goes to the same page. Only the images near the page in sight are fetched and
  held. It opens at the page Browse was on, and no longer closes when the manuscript's record arrives
  after it. The page's version and Edit wait until the view is left.
- **Browse's keys work wherever the cursor is** while it is in front, an empty Go to box included:
  Ctrl+PgDown / Ctrl+PgUp the next / previous image, Ctrl+Shift+arrow the next / previous manuscript.
  They worked only with the cursor on the page. Ctrl+arrow goes to the next / previous image too.
  Once Go to has opened a manuscript, the cursor leaves the box.

### Added

- **Print** (`desktop/print_page.py`, new), beside Cite, as on the website: this page's image and text,
  either alone, or every page's text, with the shelfmark and how to cite it. A preview
  opens first. An image has its library's credit under it, and an image alone no other.
- **Recently viewed manuscripts**: the clock beside the Go to box, as on the website.
- **The FL number** of the page on screen, with the shelfmark and the system number, in the copy
  button's menu.

### Fixed

- In Hebrew the manuscript's place on the shelf was read in the wrong order, and the right edge of
  the text's frame was cut off.
- A line of text that ends in spaces had the edge of its first letter cut at the right margin, mostly in
  FGP and PGP transcriptions.
- On a screen at 125% to 300% the last word of some labels was cut.
- A My Library file no longer shows the page list and the records of the manuscript open before it.
- At the largest text size Browse with the image fits a window 1,024 px wide; it needed 1,162 px.

Help's Browse section, the startup tip and the architecture page say so. Tests:
`tests/test_desktop_browse_bars_qt.py`, `tests/test_desktop_all_pages_qt.py`.
