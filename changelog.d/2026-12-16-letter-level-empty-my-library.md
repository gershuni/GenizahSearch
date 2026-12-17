## [Unreleased] -- Letter-level search with no My Library searches the Genizah; the scope reads "Genizah and My Library" (desktop, branch `claude/peaceful-rubin-m5v43t`)

- **No My Library, no question about its index.** With the scope "All" (the Genizah and My
  Library), choosing letter-level search in Parallels Search asked to build a letter-level index
  for My Library, and the line under the method said that index had not been built, even for a
  user who had never used My Library. A user who had upgraded to v12 read it as "the letter-level
  index is gone", though the Genizah's index was there and loaded. Now, while My Library has no
  letter-level index and holds no folder and no file, the scope searches the Genizah alone at
  letter level (`desktop/passage_local.py::passage_scope`), and nothing is asked. The run reads
  My Library once and both the gate and the search use that answer, and a result saved from a
  search of both is still judged as one. "Empty" is read from the My Library database: not
  there, or no folder and no file in it (`library_empty`,
  `shared/passage_local_corpus.py::library_in_use`: a look at its tables, then one query that
  stops at the first row). A folder counts while a scan or Re-index All is extracting its files
  again, and a database that cannot be reached or read counts as not empty: such a library gets
  the question as before. An installed My Library index is searched as before. Conditions still
  need the scope Genizah.
- **Settings after a fall back.** When a search set to letter-level falls back to chunk search
  at the moment it starts, it now runs with the chunk settings the controls show, not the ones
  letter-level search had put in place (`run_composition` checks the method before it reads them).
- **My Library alone, with nothing in it, is told so.** "My Library has no documents yet, so
  letter-level search has nothing to search in it. Add folders in the My Library tab."
  (`REASON_LOCAL_EMPTY`), instead of a build that then found nothing to build from.
- **"Search the Genizah only".** With a My Library that holds files but no letter-level index, the
  question about building it has a third answer for the "All" scope: the scope becomes the
  Genizah and letter-level search is on (`desktop/passage_local_question.py`).
- **The scope says what it searches.** The scope's third row, in the Search tab and in Parallels
  Search, reads "בגניזה ובספרייה שלי" / "Genizah and My Library" instead of "הכול" / "ALL",
  and both boxes are as wide as that row (they were 90 px). Saved scopes keep the value `all`.
  The startup tip about My Library names the new row too.
- **The Genizah by default, and a setting for it.** A session that is not restored (Restore
  State "Never", "Ask" answered No, or nothing to restore) now opens both search tabs on the
  Genizah, instead of on the scope the last session was left on: one left on "Genizah and My
  Library" used to follow its user into every session. Settings, Search, Defaults has a new row,
  "Which texts to search" / "באילו טקסטים לחפש": Genizah (until another is chosen), Local,
  Genizah and My Library, or "As last used", which keeps the old behaviour
  (`desktop/settings_search_tab.py`, `default_corpus_scope`). A restored session keeps its own
  scope, as before.
