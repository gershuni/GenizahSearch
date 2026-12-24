## [Unreleased] -- The Joins Lab shows three ways to look for the other piece (web, branch `claude/joins-lab-three-ways`)

- **Three ways, side by side.** Beside the fragment stand three cards: **Visual similarity** (with how many
  suggestions there are), **Fill in the missing words** and **Search the texts**. A fragment opens at the suggestions,
  as large images; with none known, at the missing words.
- **Fill in the missing words.** The lines of the fragment's page, with a box wherever the leaf breaks off: on the
  left, on the right, above, below, or several of them at once (the sides are first read off the transcription).
  The words typed are looked for where the tear would put them: at the start of the lines of a left piece, at the
  end of a right one's, in the first lines of the piece below or of the next page, in the last of the one above or
  of the page before. Any two of the places are enough, a line or two off does no harm, and the closest fit comes
  first, with how many of the places it has. On 47 known joins, two words in each of four lines brought the
  missing left piece first for 28 and into the first ten for 34.
- **The first and the last line of a page.** Beside the fragment's first line a box says that it is the page's first
  line, and beside its last line one says that it is the last. The words are then looked for only at about that height
  on a page, and what is written above the first line, or below the last, at the end of the page before or the start of
  the page after. When nothing stands there, one click searches the whole page. In the simple search, **Place on the
  page** keeps to the first three or the last three lines. On 33 of the known joins whose lines stand level, one line
  of words brought the missing piece first for 8 with the box and for 4 without.
- **Prefixes, Suffixes, Gap between words** at the missing words: each word also with a grammatical prefix or suffix,
  and up to three other words between two words typed beside one line. All are off at first.
- **Search the texts**: a simple search, one box as on the Search page, or line by line. Line by line says in one
  sentence what will be looked for; each line has its own place (anywhere in the line, starts it, ends it) and its
  distance from the line before. Exact is the first kind of matching; the signs are read as signs in Advanced only.
- **`|` for a line's start or end.** `|word` starts a line and `word|` ends one, in the simple search (Exact, Variants
  and Advanced), line by line and at the missing words; `one| |two` is the end of a line and the start of the next.
  A note beside the boxes says so. At the missing words the sign is exact: the words, all of them, begin or end the
  line, one line after the other as on the leaf. When no page has them so, one click searches without the sign.
- **Brackets at the missing words** are looked for as typed, as in the regular search: `]word` finds only a word that a
  transcription has right after a hole, beside the other words typed with it. A word typed without a bracket is found
  with and without: pages that have it only with one were missed. "Starts it" and "Ends it" with two words or more also find the pages they missed.
- **The results come in sight as they are found.** Once a search runs its form folds into one line, what was asked
  for, with "Change the search" beside it; under it how many pages are read, Stop, and the first results.
- **The fragment's own panel** has three tabs, Image, Text and Known joins (with their number); the text and the
  known joins used to be far down the page. A known join is a card with its image, Compare, and a way to work from it.
- **Results.** A search's results are rows with the lines that matched, the words marked; look-alikes are cards.
  Marks are words (Fits, Maybe, No), a second click takes one off, and they stay from one search to the next.
  **Only visual similarity suggestions**, beside the count, narrows a search's results to those the visual similarity
  also suggests, and says how many they are. The missing words, which give the 100 closest fits, are looked for in
  every suggested fragment too, and those that fit come after the 100. A search with more than 300 results runs again
  when the page is opened again: it came back with 300 of them, as if they were all. Images can be made larger or
  smaller. The table shows what each fragment holds; a click on a shelfmark compares.
- **What the suggestions are.** They come from an algorithm that went over about half of the Genizah fragments; the
  page calls them suggestions and says so.
- **No size filter.** "Exclude size mismatch" and Compare's "Size mismatch" warning are gone: they took two pieces
  of unlike width for a poor match, and about half of the known physical joins are that unlike. An older link that
  had the filter on opens without it.
- **Compare**: the words found are marked in the text, and their lines stand right under the image as well; a click
  goes to their place. A page with two machine readings shows the one the words were found in. The arrow keys go to
  the previous and next result, and with Shift to the previous and next image, as in Quick View. The marks have their
  words, "Add to Puzzle" can be seen, and Previous and Next, with their arrows, stand the right way round in Hebrew.
- **Start over** clears the search and keeps the fragment and its marks; **Change** goes back to the start page.
  They replace Reset.
- **Faster line searches.** A search for lines of words keeps to one page at a time and no longer reads whole
  manuscripts: 5 to 28 times faster on the searches timed. Lines that run on to the next page are not found in the lab.
- **On a phone** the fragment is a strip at the top and the three ways are one row under it.
- **The Help Center's Joins Lab page** is written anew for all this, in both languages. On the whole Help page a
  Hebrew tip has its side line on the right.
- Links and sessions from before open as they did: words typed at Line by line, Visual Similarity alone at the
  first way.

### Internals
- New: `shared/line_marks.py`, the `|` read; `shared/torn_lines.py` (`SearchEngine.search_torn_lines`, run in the search workers); `web/pages/joins_ways.py`,
  `joins_fill.py`, `joins_sentence.py`; `web/components/joins_fragment_panel.py`, `candidate_cards.py`,
  `joins_simple.py`, `joins_live.py`. `create_joins_lab_page` shrank by 250 lines; its
  ceiling in `tests/test_size_ratchet.py` follows.
- `shared/indexer.py`: the text positions `first_lines` and `last_lines` (`EDGE_LINES`), alone or with a place in the
  line (`first_lines+line_start`); `execute_search` and an edition's page take them.
- `shared/search_engine.py`: the `one_page` option of a line search leaves out the whole-manuscript documents; a line
  search hands over its first rows while it runs, as the others do.
- `web/components/result_keys.py`: Quick View's arrow keys, now Compare's too. `SearchEngine.get_page_readings(uid)`: the
  text of every machine reading of a page.
- A Joins Lab search whose page was closed ends, and frees its worker.
- A shared link and the kept session carry `way`, `fill` and `t` (`web/joins_lab_link.py`, `web/joins_lab_storage.py`).
- Tests: `test_line_marks.py`, `test_torn_lines.py`, `test_page_edge_lines.py`, `test_joins_live.py`, `test_joins_simple.py`, `test_candidate_cards.py`,
  `test_joins_fill.py`, `test_joins_fragment_panel.py`, `test_joins_sentence.py`, `test_joins_ways.py`; the lab's
  older tests follow the new page.
