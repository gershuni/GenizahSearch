## [Unreleased] -- Two exclude filters named for what they read (web + desktop, branch `claude/great-knuth-adapqk`)

The search page had two filters that both took words to exclude, under names that did not say
which text they read: **Exclude Words** (More options; the transcription, after the search) and
**Text Filter** (Search only in…; the catalog record, before the search). They are now
**Exclude words in the text** / החרג מילים בטקסט and **Catalog description** / תיאור בקטלוג,
in the search page, Parallels Search, Catalog Browse, the desktop app and Help.

- The exclude box no longer forces right-to-left in the English interface: the fixed `rtl` cut
  the start off its placeholder on a narrow screen (`web/pages/search.py`). Its placeholder is
  now the shorter "Space-separated words".
