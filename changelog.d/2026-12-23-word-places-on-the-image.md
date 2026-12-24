## [Unreleased] -- Browse: a word of the text and its place on the image (web + desktop, branch `claude/word-image-hover-viewer-706a35`)

Off by default (`WORD_POSITIONS_ENABLED`) and without data yet: the code and its tests only.

- **Both ways, in both apps.** Pointing at a word of the transcription marks its place on the
  photograph, and pointing at the photograph marks the word. A click brings the other pane to it.
  With the keyboard, Tab into the text and the arrow keys walk its words. On a phone, a tap on a
  word shows a strip cut from the photograph, and a tap on the photograph the line of text. A
  switch beside the line numbers hides it; it shows only on a page that has places.
- **One file, one set of rules** (`shared/word_positions_service.py`, `shared/word_positions.py`): a
  read-only SQLite file with the readings of each photograph and the fit from the photograph to each
  image the apps may show. FGP's own positions serve only the edition they were made for (sha256 of
  its text). Any other text is matched, word by word, to the page's automatic reading.
- **Word, then line, then nothing.** A word that cannot be matched is marked by its line, with a
  paler colour and a dashed edge. A page whose text does not match, or whose image was not compared with the
  photograph, or has other proportions than it had then, shows nothing.
- **Marked as with a highlighter pen.** The paper takes the colour and the ink stays dark, in a box with
  rounded corners. The recogniser's own cuts are uneven and stop about 0.7 of a letter short of a
  word's right edge (59,538 words compared with FGP's hand-placed ones); `straightened` makes them
  even boxes along the line and moves their ends out, never as far as the next word.
- **An image upside down is noticed.** A library's own image is sometimes the same photograph turned
  round, which its proportions do not show. Both apps look whether the words lie on ink
  (`shared/word_positions.py::standing`): the places turn with the image, or are not shown.
- **The image is known by the address Browse chose** (`web/components/word_positions.py::page_image`), or
  the one the viewer turned to when that failed (`manuscript_viewer.js::turnTo`): a library may number
  its images across volumes (Manchester), by leaf (Oxford) or by its own scans (Katz), so an address
  alone does not tell whose page it is. The website's image answers say whether they are the page's own
  (`Server-Timing: page-image`, `web/api.py`): NLI's address answers a page it lacks with another
  page's image, which is never marked; nor is a Cambridge image chosen by its position alone, in either
  app. The desktop knows a Katz page's image by the scan chosen for it (`ManuscriptViewerWidget.katz_place`). **An image kept by a browser or Cloudflare from before this
  release says nothing**, so it shows no places until it is a week old or the cache is purged.
- **The credit names the source of the places** (FGP, or Kraken with the PP-OCRv6 model), apart from
  the credit of the text.

Tests: `tests/test_word_positions.py` (matching, geometry, the file), `tests/test_word_positions_web.py`
with `tests/js/word_positions_check.js` (the page's script), `tests/test_word_places_qt.py` (the
desktop's panes, and the real Browse tab).
