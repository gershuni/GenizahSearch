## [Unreleased] -- Letter-level search: Quoted texts filter copies of a short quotation (web + desktop, branch `claude/exodus-cited-filter-check-206ef4`)

- With Quoted texts set, a letter-level search now moves to Filtered every manuscript that
  matched only the quoted lines: copies of the quoted book, and commentaries, codes or
  translations that quote the same lines. A manuscript stays in the main list when it matched at
  least one exact 5-letter stretch of the pasted text that is not part of the quoted text.
  Filtered rows say "Found in source text".
- Before, a manuscript was filtered only when its whole matched passage, margins and merged
  neighbours included, was one unbroken stretch of the quoted text, so a quotation shorter than
  a matched passage never was. On a midrash quoting two verses of Exodus, all 163 manuscripts
  stayed in the main list; now 13 do, none of them a Bible manuscript.
- The quoted stretches of the pasted text are the 12-letter runs found in the quoted text, plus
  8-letter runs that lie beside such a run in both texts, within 30 letters (what is left of an
  abbreviated quotation). Eight letters the quoted text has only somewhere else are the pasted
  text's own. A matched stretch counts as the manuscript's own only when it lies in order with
  the rest of its match, so five letters that happen to recur elsewhere on the page do not keep a
  copy in the main list.
- Desktop, "Also very short passages": further pages in listed manuscripts that the second search
  filtered (quoted texts, duplicate photographs) now have their own amber group, "Further very
  short passages, in manuscripts listed above — Filtered", instead of being mixed in unmarked; the
  Manuscript Viewer shows why a page in either staged Filtered group was filtered, and an export of
  the staged groups gives four groups.
- Saved results keep the classification they were saved with until the search is run again.
- `shared/passage_quoted.py`; `PassageHit.cores`; `docs/specs/passage-matching-algorithm.md`,
  section 9.4.
