## [Unreleased] -- Fuzzy is chosen inside Variants; Basic is the level a session starts with (web + desktop, branch `claude/fuzzy-inside-variants`)

- **Fuzzy is a choice of the Variants mode.** The mode lists no longer have a Fuzzy item: once
  Variants is chosen, a row under the search line offers the three levels, the × box, a gap, then
  **~ Fuzzy** (one choice at a time; the × box only for the levels). With the slider that
  Settings turns on, Fuzzy sits after the slider. Under Variants in the open list a smaller line
  reads "Includes Fuzzy (~)" / "כולל מקורב (~)". The sign `~`, links (`mode=fuzzy`), saved
  modes, search history, the searches offered after an empty search and the API still choose
  Fuzzy, and a search's mode is still named Fuzzy / מקורב (the results, history, exports,
  analytics). Choosing Variants in the list opens the level last chosen, not Fuzzy (on the
  desktop, Fuzzy when it is Settings' default variant level). Parallels
  Search's chunk method and the Joins Lab keep their own Fuzzy.
- **On the website, one Variants item.** The list's three Variants items are one, "Variants
  (?)"; the levels are chosen beside it, so the list is narrower.
- **The mode list stays in its place.** In both apps the mode list, the Search button and the
  buttons after them no longer move when the mode changes. On the desktop the Gap, Tabular Search
  and the Transcriptions list sit between the query box and the mode list, and the query box
  takes up the room they leave. On the website the first line holds the query box, the mode list,
  Search and the tool buttons; the Gap, Tabular Search and the Transcriptions list are on the line
  under it, with the mode's own choices (the Variants levels and Fuzzy, Advanced's switches,
  Title's Fuzzy search), so they take no line of their own; that line is hidden in a mode that
  shows none of them. Where the first line is a little short of room, Search shows its icon
  alone; where it is too narrow for both, the mode list, Search and the tool buttons take a line
  of their own, in every mode alike. The list is wide enough for its longest name
  ("Advanced (&) · Regex"), which was cut off on the website.
- **The mode lists are in two groups.** Exact, Variants and Advanced, then a line, then Title,
  Catalog, Shelfmark and PGP Tags, in the same order in both apps.
- **Basic is the level a session starts with, in both apps.** The desktop started at Extended;
  new installations, and anyone who never chose a level, now start at Basic, as the website does.
  A level chosen before (in Settings › Search › Defaults, or kept by a restored session or a
  history item) is kept. Restore default settings gives Basic.
- **Settings › Search › Defaults.** The search mode no longer offers Fuzzy; the default variant
  level does (beside the slider, a Fuzzy box). A default of Fuzzy saved before opens Variants with
  Fuzzy chosen, and is saved the new way at the next OK.
- **Texts.** The "?" of the mode list says Variants includes Fuzzy; Fuzzy's line is in the
  Variants level's "?", after Maximum. Help (both apps, both languages), the startup tip on the
  signs, the shortcut tooltip ("Variants Fuzzy: ~") and the home page say where Fuzzy is now.
