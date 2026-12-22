## [Unreleased] -- All pages: every page's image beside its text (web, branch `claude/all-pages-two-panes`)

### Changed

- **Browse's All pages shows the images** (`web/pages/browse_all_pages.py`, called from
  `web/pages/browse.py`'s Full Manuscript View): every page's image in a pane beside that page's
  text, the image the narrower. The two panes scroll in step page by page: read on in the text
  and the image pane turns to that page; scroll the images and the text follows. On a phone the
  image pane sits above the text, both scrolling in step.
  - Each image comes in as it scrolls into view, drawn 800px wide; zooming in past 100% brings
    the full image. The Reading Desk's controls, one row per page: zoom, rotate, the image
    adjustments, reset, and dragging. The mouse wheel scrolls the pages; Ctrl+wheel (a
    trackpad's pinch) zooms.
  - Each page carries its library's credit and link, by the single page's rules (NLI's where
    NLI's image is shown, the library's own otherwise, the Bodleian's leaf for Oxford). Each
    Oxford page's leaf and side come from the catalogue, matched through the library's own file
    names where a manuscript has several leaves, as the single page finds them; a page the
    catalogue cannot place shows NLI's image. An image that fails falls back as on the single
    page (an Oxford page the reader shows from NLI is then tried at its Bodleian side, as there),
    and its own page's credit changes to NLI's (`switchImageCredit` looks within the
    image's page, `data-credit-scope`; elsewhere the page has one credit, as before); a page with
    no image keeps its text, with a quiet "Image not available" in its place.
  - The view's tools, beside its page count: the images hidden or shown (the text then has the
    width, and the images come back at the page the text is on), line numbers, the text's size;
    then copy (every page's text under its number, then the manuscript's citation), print
    (every page's text, as the print menu's "all pages" prints it), and Parallels Search on
    every page's text. Line numbers and the images change on the page as it is, the reader's
    place kept; line numbers are the single page's own setting.
  - Unchanged: the print sheet (the text alone, with its credit), export, search highlighting.
  - In the text pane a long unbroken line wraps rather than pushing the line numbers out of
    sight, and a page's id reads in its own order, left to right, in Hebrew too.
- **The Reading Desk's image viewer is a static file** (`web/static/reading_desk_viewer.js`),
  loaded once with the page; it was sent as a script with every drawing of the desk. The desk
  behaves as before. `rdSyncPanes` (`web/static/reading_desk_place.js`) takes All pages' panes,
  and follows their scrolling itself, so a fast scroll, a dragged scroll bar or a page of text
  longer than the pane is followed too; at the top of a pane its first page is the one read,
  however short. The desk's own sync is unchanged.
- Tests: `tests/test_browse_all_pages.py` (each page's image, its address and size, its credit by
  library, the second volume's suffix, Oxford's leaf for each page through the real catalogue
  (the third page of MS heb. e.40/55 is 55(b)a), NLI's image for a page it cannot place, a page
  with no image, the image tag
  and its fallback handler, the sync call, the view's tools in their order and what each does,
  the copy's text, and the view's wiring in `browse.py`); `tests/js/all_pages_credit_check.js`
  (a later page's fallback changes its own credit, not the first page's; an Oxford page shown from
  NLI falls back to its Bodleian side and credit);
  `tests/js/reading_desk_viewer_check.js` with `tests/test_reading_desk_viewer_js.py` (listeners
  installed once, a drawing forgets the old views, the full image on zoom and never over a
  fallback, the wheel); `tests/js/reading_desk_place_check.js` gains All pages' sync (a jump
  across a long page, the pane being scrolled not followed back, the last short page, a short
  first page, the images shown again at the text's page, the desk's call unchanged).
