## [Unreleased] -- Browse by Identification: an author's number is what the author lists (web + desktop, branch `claude/browse-author-numbers`)

### Fixed

- **The number beside an author is the number of manuscripts that choosing the author lists.** It counted
  titles: a manuscript recorded under two works of Maimonides counted twice (6,832 in the list, 5,164
  manuscripts). 33 authors named only in records that also have a work were missing from the list. The
  whole list is also read faster, 0.4 s in place of 3 s (`shared/fjms_service.py`); the numbers kept
  beside the catalogue are counted again once.
- **The domains of a row keep one order**, the catalogue's; it was another one at each start of the program.

### Changed

- **Desktop: the author and work lists follow every filter**, not the domain only: the words, PGP,
  scholarly transcription, library and manuscript features. A name no longer leads to an empty list. The
  chosen author or work stays marked, with 0 where the filters leave nothing of theirs.
  `get_browse_authors` and `get_browse_works` take the filters of `get_browse_results`, through one WHERE
  (`_browse_where`), so that the numbers and the list cannot differ.
