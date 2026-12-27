## [Unreleased] -- Desktop: the Joins Lab rebuilt after the website's (desktop, branch `claude/desktop-joins-lab-30cc90`)

### Changed

- **Three ways to find the other piece, as on the website**: Visual similarity, Fill in the missing words, and
  Search the texts (one box, or line by line). They were a mode menu, a grid of lines and a toggle, all on show at
  once. Each way keeps its own results, and the reader goes from one to another without a new search.
- **What is searched is said in a sentence** under the form. When the search runs the form folds into that
  sentence, with the progress and Stop beside it; Change the search opens it again.
- **The fragment stands at the side**, its image over its text, with its known joins in a second tab.
- **The results** show the matching lines beside each picture (or the pictures alone, or a table), and every
  button of a result has its name where there is room. The marks are Fits, Maybe and No, and set the colour of the
  result's edge.
- **Compare** goes from one result to the next itself: the separate "Browse results" window is gone. Each side has
  its image over its text, and the words found are marked.
- "Re-anchor" is "Work from it", "Candidates" are results, and the rest of the wording is the website's
  (`shared/genizah_translations.py`).

### Added

- **Fill in the missing words** (`desktop/joins_fill_form.py`): the fragment's own lines, with a box wherever the
  leaf is torn. The search is the website's (`shared/torn_lines.py`), run on the reader's computer.
- **The places of words on the image**, in the fragment's panel and on both sides of Compare.
- **The Version list** over the fragment's text and on both sides of Compare (`desktop/page_versions.py`): the
  versions, order and default of Browse and the Manuscript Viewer. Compare opens a result on the version that has
  the words found. The form of the missing words has the lines of the version chosen, and says whose they are; when
  another version is chosen, the words typed move to the line that has the same text.
- **A start page** with torn fragments to try the lab on, and the manuscripts viewed lately.
- The first results are shown while the search still runs.
- **Only visual similarity suggestions**, beside the words to search as well as over the results, whenever the
  fragment has suggestions: only what looks like the fragment too. Chosen before the search, those fragments alone
  are searched, so a common word takes seconds and none of them is missed.
- **Start over** in the lab's top bar closes the fragment and goes back to the start page; **Clear search**, in the
  forms, clears only what was typed and found.

- **`|word word|` in Fuzzy** finds the words where they are a whole line (`text_position='whole_line'` in
  `execute_search`; the website's forms do not ask for it yet).

### Removed

- **The "size mismatch" warning** on a result. The sizes themselves are still on every result.

The lab was one file; it is now `desktop/join_workbench.py` (the window) and fourteen `desktop/joins_*.py`
modules, listed in `docs/architecture/OVERVIEW.md`. Help's Joins Lab section is rewritten in both languages. Tests:
`tests/test_desktop_joins_*.py`, `tests/test_join_workbench*.py`, with `tests/joins_lab_desktop.py` as their helper.
