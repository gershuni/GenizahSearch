## [Unreleased] -- Counts say shelfmarks, one says one; the button says "Search within the results" (web + desktop, branch `claude/magical-dirac-vppl3d`)

- **One line, two counts.** The results bar showed "133 Results" and, beside it, a button
  "Search within 113 manuscripts": two numbers that read as counts of the same thing. The count
  now says both, "133 Results, in 113 shelfmarks" / "133 תוצאות, ב־113 מספרי מדף", and the
  button says only what it does: **Search within the results** / **חפש בתוך התוצאות**. With a
  filter the shelfmarks are still the whole list's, which is what Search within searches: "12 of
  133 Results, in 113 shelfmarks (Only PGP)". A cut-off list says "+" on both ("1+ Results, in
  1+ shelfmarks"), as the button did. The badge after the click: "Searching within 113
  shelfmarks" / "מחפש בתוך 113 מספרי מדף".
- **One is singular.** "1 Result, in 1 shelfmark" / "תוצאה אחת, במספר מדף אחד" (not "1
  Results"), and the same for the badge ("Searching within 1 shelfmark"), the desktop status line
  ("Showing 1 of 1 result"), a tag search, the parallels count ("1 Result", "1 match in 1
  shelfmark"), the shelf picker ("1 shelfmark chosen", both apps, one helper:
  `shared/shelfmark_tree_limits.py::chosen_text`) and the criteria total ("1 shelfmark has these
  features"). A cut-off "1+" stays plural. The count line and the badge are worded once for
  both apps, in `shared/results_count.py`.
- **Shelfmarks, not manuscripts, wherever records are counted or picked.** What is counted is one
  catalogue record, a shelfmark, whether it holds a torn leaf or a whole codex; "manuscripts" read
  as whole books, and "documents" would clash with a document as PGP means it (a text that can
  span several shelfmarks). So every count of records and every set you pick or exclude now says
  shelfmarks / מספרי מדף, in both apps and both languages: Exclude known shelfmarks and the
  Excluded shelfmarks list (with its export sheet and headings), the criteria totals ("5
  shelfmarks have these features", "These criteria cover all … shelfmarks"), the shelf picker's
  counts and limits, Go to's recent list, the parallels counts and the "N of M shelfmarks" filter
  lines, the catalogue offer under an empty search ("5 shelfmarks whose catalogue records mention
  …"), the export summaries ("Total Shelfmarks Found"), and the Help and startup tips that quote
  them. What you view, page through or open is still a manuscript (the viewer, "Exclude this
  manuscript", Main Manuscripts, previous / next), and web addresses, API and MCP names, saved
  settings keys and past What's New text are unchanged. The Help anchor `#exclude-manuscripts`
  keeps its name so old links still land.
- **Not changed here:** the home page's "Manuscripts" tile and the "255,000+ manuscripts" prose
  (the site's description of the corpus, a separate decision).
