## [Unreleased] -- The measuring tools: faults found in a review (web + desktop, branch `claude/fix-review-a`)

### Fixed

- **Manchester's images are those of the page.** The list of a manuscript's images is in the order of their
  names, leaf 10 before leaf 2, and a page's number was taken as a place in it. In 85 manuscripts (665 pages) the
  desktop's Joins Lab showed another leaf's image, and the Puzzle could give a fragment another leaf's size. The
  image is now found by the page's own photograph; the Puzzle gives no size where the image's leaf is not certain
  (`shared/library_images.py`, `shared/puzzle_true_size.py`).
- **Browse, both apps: the image of the page in 88 Manchester manuscripts.** Those of ten leaves or more showed
  another leaf's image beside the text, for the same reason (`shared/nli_crossref_service.py`).
- **Puzzle, desktop, with "Same scale" on:**
  - a saved fragment whose image did not come keeps its place among the others when they are resized and saved;
  - a fragment that is deleted and put back goes through the resizes made meanwhile;
  - resizing all together stops before a fragment becomes too small to be saved, or too large to be drawn.
- **Puzzle, desktop, "Extend the lines":** the lines of a photograph that the library gives upside down are turned
  with it. A fragment whose list of images did not come can have a line drawn on it by hand.
- **Puzzle, desktop, the exported picture** has no lines of a fragment whose image could not be fetched, and says
  that not all is at one scale while a size is still being looked up.
- **Puzzle, desktop: the background is stored as it is seen.** Taken away or put back with the slider, it was
  not so when the puzzle was opened again, nor in an exported picture. Turning the page of a Bodleian photograph no
  longer takes its background away.
- **Scales set by hand are not lost** when another program holds the settings file for a moment as the program reads it.
- **What fits in a gap, desktop:** Delete pressed while a copy of a word is being dragged no longer raises an error or
  moves another copy.
- **Full screen, desktop,** does not open the last page's image, under this page's scale, while a page is loading.
- **Joins Lab, line spacing:** it is computed for photographs delivered turned a quarter too, and a page whose
  place on its bifolio FGP marks as an error is not relied on (26 pages).
- **Tips, desktop:** "Extend the lines" and pressing a line of writing are told of only where the places of the
  words are there.
