## [Unreleased] -- Marked words in the letter-level search (web + desktop, branch `claude/letter-level-parallels-handoff-760cc3`)

- A word or phrase marked in the source text with an asterisk on each side, as in `*word*`, does
  not change the search: the text is searched without the marks. A marked word found within 24
  letters of a parallel's match is shown with that parallel (a mark on the web, the score column on
  the desktop, and the page and source text around it), and the results offer "Show only parallels
  with a marked word nearby". `shared/passage_cues.py`, `web/pages/parallels_cues.py`,
  `desktop/passage_cues_view.py`; Help describes it on both apps.
- Parsing is conservative: a pair counts only on one line where every asterisk pairs up, at word
  edges, around at least three letters. A manuscript added as a witness is never parsed: its text
  is a transcription, not the researcher's marks.
- With "Also very short passages", the very short passages follow the filter too, and on the web a
  manuscript whose only marked word is in a very short passage stays listed, by its best row, with
  that passage shown under it. When the first search finds nothing, the filter is offered for what
  the second found. On the web the downloads' very short passages follow the filter, as shown.
- In a search with several witnesses, a manuscript shows the marked words every witness found
  there, including one whose match was filtered as known source text.
- The downloads (Excel, Word, JSON) do not include the marked words.
