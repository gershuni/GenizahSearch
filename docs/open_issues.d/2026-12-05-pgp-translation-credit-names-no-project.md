## P3 web: A Princeton Geniza Project translation's credit does not name the project in words
Where: `shared/transcription_credits.py::resolve_transcription_credit` (the `KIND_TRANSLATION` branch)
Opened: 2026-12-05

A PGP edition's credit is headed "Transcription: Princeton Geniza Project", but a PGP translation's
is headed "Translation into <language>" (or "Translation"), followed by the translator and
"Available at <the document's PGP address>". The project is named only through its address. The
plain pages now add the project's name and site under such a credit
(`web/record_page.py::source_note`), but the shared credit itself is unchanged, and the printed
reading sheet, the Word export and the citation chip still give no words saying whose project a
PGP translation comes from. Fix sketch: a PGP translation's heading names the project, as an FGP
translation's falls back to "FGP (Friedberg Genizah Project)", once the form is agreed; the
credit tests (`tests/test_word_export_credit.py`, `tests/test_citation_chip.py`) follow, and
`source_note` then adds nothing there.
