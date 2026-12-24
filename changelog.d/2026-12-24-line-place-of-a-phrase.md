## [Unreleased] -- "Line starts" and "Line ends" find a phrase wherever it opens or closes a line (web + desktop, branch `claude/line-place-search`)

- **Most pages were missing.** With the text position "Line starts" or "Line ends", a search for two words or more
  gave only the pages where each of the words opened (closed) some line of its own. Exact, `ברוך אתה` at a line's
  start: 787 pages; now 3,712. At a line's end: 237, now 1,505. The same in Variants and Fuzzy, on the Search page
  and in the desktop app. What was found was right, and is still found.
- Not changed: a single word, "Start of text" and "End of text", Advanced, Regex, and lines named by number (`L3:word`).

### Internals
- `SearchEngine._execute_search_leg`: the position's own field holds a line's first (last) word alone, so several words
  are looked up as with no position, and each match is held to its place as before; a whole manuscript then gives only
  matches over a page break, held to the place too. Faster than before on the searches timed (9.8 to 5.2 s, 11.4 to 7.5 s).
- Checked on the main index against every match of the same search with no position: none missed, none out of place.
- Tests: `tests/test_line_place_of_a_phrase.py`.
