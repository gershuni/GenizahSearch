## [Unreleased] -- The dictionaries switch: its letters alone, no "New!", its hint under the text's head (web, branch `claude/manuscript-page-toolbars`)

### Changed

- **The dictionaries switch on Browse is its letters עع alone** (`web/components/blau_panel.py`,
  `web/components/dictionary_lookup.py`, `web/static/common.css`): a round button as the text head's
  other icons (copy, print, line numbers), in their colour and at their size, named "Judeo-Arabic
  dictionaries" in its aria-label and its tooltip saying what a press does. It was a grey outlined
  pill with the letters and a bold label from 640px. Turned on, it is tinted, as before.
- **Its promotion has ended for good**: no amber highlight, no "New! ... !" label and no amber dot
  on a phone until the visitor first turned the lookup on. The lookup itself is unchanged and still
  starts off for each visitor. `/reset-hints` no longer has a dictionaries mark to forget, the
  "New!" label's translation is gone, and the `dictionary_switch` event in PostHog sends `on` alone
  (no `was_new`).
- **While the lookup is on, its hint and "type a word" are a small row under the text's head**,
  above the text ("Click a word to look it up in the dictionaries" and the keyboard button;
  `DictionaryLookup.switch(..., hint_row=)`, `web/pages/browse.py`). In the head they took a line
  of their own: at 1440px the head is now one line, on or off. The reading mode still moves the
  switch and "type a word" into its bar and back (`browse_reading.place_dictionary` puts each back
  where it was drawn), and hides the row.
