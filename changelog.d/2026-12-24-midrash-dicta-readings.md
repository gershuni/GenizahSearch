## [Unreleased] -- MiDRASH-Dicta: newer automatic readings beside MiDRASH-v0.8 (web + desktop, branch `claude/genizah-llm-transcription-release-655065`)

### Added
- **A second automatic transcription, in dated batches.** Pages with a MiDRASH-Dicta reading are searched in
  it and in MiDRASH-v0.8 together: one result per page, which says in which text it was found. The page
  opens on the newer reading unless a scholarly edition leads it, and the version chooser has both
  (`shared/new_readings.py`; website: `NEW_READINGS_ENABLED`, off by default).
- **What is new.** A result that neither v0.8 nor a scholarly edition has is marked, with the month its text
  was added, and "Matched in" can show the new results only, or those since a month.
- **Desktop.** The readings are one download (`readings.db`, `shared/readings_data.py`); their search index is
  built on the computer in the background (`desktop/readings_index.py`). Until it is ready, and without the
  file, everything is as before.
- **Word places on the image** work on the new readings as on v0.8, in Browse and in the desktop's Manuscript Viewer. On the desktop their file
  (`word_positions.db`) is a download of its own, and whoever has it sees them: no switch to set.
- **The marked word is easy to see on the image** (website and desktop): its line is lit by a light band and the
  word has a thin border. A button beside the switch can also enlarge the word, in its place or in a corner of
  the image, sets how many times, and turns the band off.
- The credits in citations, copies, prints and exports name MiDRASH and Dicta where the text is theirs.
- **Help** describes the two automatic transcriptions and the words on the image, in both apps and both
  languages; the website's only while each is served (`web/pages/help.py`, `Help.html`).
