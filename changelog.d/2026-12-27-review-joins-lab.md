## [Unreleased] -- Joins Lab: corrections after a review (desktop, branch `claude/fix-review-b1`)

### Fixed

- **A page of a manuscript's second or later volume shows its own text, corrections and image** on its card, in Compare,
  in the missing words of the other page, and when it is opened from Browse or with Work from it. It had those of the
  page with the same number in the first volume.
- **Browse, in the Joins Lab, opens the page on show, in its volume**: of a result, of the page its card or Compare was
  turned to, and of your own fragment. It opened the manuscript at its first image.
- The text of the last page no longer stands under the next one's number while that one is read.
- A page found by the leaf's other side never has a neighbouring page's text, and the fragment itself is no longer among
  the results of a search of both sides.
- A search that was stopped, or dropped for another one, says so, in the export too: "Partial results", and where it
  applies "The other side was not checked".
- A chosen library or domain stays chosen while a search runs, and is dropped only when the finished results do not
  have it.
- When more results come, the list stays where the reader scrolled to.
- One way's results no longer stand under another's name for a moment.
- A page that fits the tear in two ways is explained by the better one, which is the one it is ranked by.
- The words typed at the tear are kept with the session for every page, and for a side that was taken off.
- After Sign out, the drafts of the reader who was signed in are no longer in the lab's lists of versions.
- Lines kept by version 12.7.0 and earlier are searched as they were: options set on a box of several words, and
  phrases with "or" between them.
- A search of signs with no word (`|/|`) no longer raises an error.
- The material is said on the results' cards, in Compare and beside the fragment, and Compare says why a result is there
  (other side, visual similarity).
