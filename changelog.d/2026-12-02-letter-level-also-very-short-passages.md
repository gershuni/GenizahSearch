## [Unreleased] -- "Also very short passages" in the letter-level search (web + desktop, branch `claude/letter-level-parallels-handoff-760cc3`)

- The Passage length menu gains "Also very short passages" (web Parallels, desktop Composition
  Search). It runs two searches with the same text, witnesses, width, depth and restrictions:
  "Also short" (28 letters, margin 12) first, then a very short rule (20 letters, margin 8). The
  first list shows as soon as its search ends.
- What only the second search found is kept apart. Manuscripts it alone found form their own group,
  "Found only in very short passages". In a manuscript the first search already listed, a new page,
  or a new passage not joined to one already returned, appears under that manuscript ("Further very
  short passages"); it is never a second entry and never a second vote in a multi-witness fusion.
  Pages the second search filtered (a duplicate photograph, a known source) stay as evidence, marked
  as filtered; a manuscript it alone found, but filtered, is kept apart from the group and not
  counted in it (on the desktop a group of its own, in the Filtered group's amber).
- Measured on the production index for a Talmud passage and a piyyut: the second search added 137
  and 128 manuscripts at normal depth, 991 and 564 at deep. A search stopped during the first
  search runs no second one; a stopped or failed second search says its group is incomplete.
- Downloads carry both groups: on the web an Excel column, Word sections and a `very_short_passages`
  key in the JSON; on the desktop every format (xlsx, csv, docx, txt). Manuscripts found only by
  the second search are not kept when the web page reloads, and the page says so.
- `shared/passage_policy.py::STAGED_LENGTHS` and `compose_stages`, `shared/passage_stages.py::merge_stages`,
  `web/pages/parallels_stages.py`, `desktop/passage_staged.py`. The public API does not offer it.
