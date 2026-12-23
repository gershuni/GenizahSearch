## [Unreleased] -- The words of a search stay at the top while its results scroll (web, branch `claude/search-words-in-bar`)

### Added
- **The search's words in the bar that stays.** The form scrolls away with the page, and with it what
  was searched for. From then on the results bar shows the words and their mode, like a search box, in
  the free part of its page-number row, so the bar is no taller; with one page of results the row lies
  over the list's first line. A click goes back to the form, open, with the cursor in the box
  (`web/pages/search_words_bar.py`, `web/static/common.css` `.results-top-row`). The words are those of
  the search shown, not what was typed in the box since.
- **On a phone a bar stays at the top too**: the search's words alone. The count, the filters and the
  page numbers scroll with the list, as before; the page numbers are also under the list.
