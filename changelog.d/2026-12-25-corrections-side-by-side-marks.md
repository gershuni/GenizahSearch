## [Unreleased] -- Corrected readings: what changed is marked side by side too (web, branch `claude/ecstatic-golick-e7a860`)

- With the two readings side by side, the words that differ have a pale mark in each, and **Mark the changes** takes
  the marks off (`shared/text_changes.py::sides`, `web/components/changed_words.py`): on a correction's page and in
  My Edits & Comments. A page read anew almost whole opens without them, since they would cover it.
- The other view is now called **In one text**; it was "Changes marked", which both views now are.
