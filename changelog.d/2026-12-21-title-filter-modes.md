## [Unreleased] -- The title filter reads an exact phrase, all the words or any of them (web + desktop, branch `claude/multi-select-title-filter-928f5c`)

A user asked to filter search results by title for "תענית או תעניות או צום או צומות" in one go.
The title filter applied after a search now has a mode beside its text:

- **Exact phrase / ביטוי מדויק** (the default): the text as typed, one case-insensitive
  substring of the title -- what the filter always did.
- **All words / כל המילים**: every term is in the title.
- **Any of the words / אחת המילים**: at least one is.

In the two word modes the terms are split on spaces; when the text holds a comma, the commas
split it instead, so a term may be several words ("צום גדליה, תענית"). Quotation marks group
nothing, since Hebrew titles hold them inside words (שו"ת). Each term is still a substring
("תענית" does not find "תעניות"). "Does not contain" negates the mode's verdict.

- One rule, `shared/title_filter.py` (`title_terms`, `title_matches`), read by the website's
  Filter Results panel (`web/pages/search.py`: the mode is a menu inside the title box, whose
  column is now the wider one; a select under the box read as a separate control), the desktop
  Search table's Title column (`desktop/result_view.py::text_matches`) and the desktop Parallels
  Search Title column (`desktop/comp_view_filter.py::text_matches`).
- Desktop: three choices in the Title column's filter dialog
  (`desktop/column_filter_dialog.py`, `title_modes=`); the rule keeps its `mode`, saved with the
  session. A rule saved before has none and reads as the exact phrase.
- Only the title takes a mode here; the desktop's other columns follow in
  `2026-12-23-column-filter-modes.md`.
- Both apps show "words are separated by spaces; for terms of several words, separate them with
  commas" while a word mode is chosen.
- Website: Enter in the shelfmark, title or text filter box applies the filters, as the panel's
  Apply Filters button does; before, it did not apply them.
- Tests: `tests/test_title_filter.py`.
