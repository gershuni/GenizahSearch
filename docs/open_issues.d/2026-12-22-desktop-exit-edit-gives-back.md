## P3 desktop: Exit Edit (Cancel before) gives back the text from when Edit was pressed, even under another page or result
Where: `desktop/result_dialog.py::ResultDialog._rd_cancel_edit`, `genizah_app.py::GenizahGUI._browse_cancel_edit`
Opened: 2026-12-22

Both windows keep a copy of the text on screen when Edit is pressed (`_rd_original_edit_text`,
`browse_original_edit_text`) and Exit Edit puts it back. Edit mode stays on when another page or
result is shown (next or previous, a page number, another volume, View All, a My Library file), and
the Version chooser stays usable while editing, so Exit Edit there puts the first page's text, or
the version shown before, under the new page's number, title and citation. Cancel did the same
before Exit Edit replaced it. Found in review of the toggles and Exit Edit change, from the code.

Fix sketch: keep the page's identity with the copy and, when it no longer matches the page shown,
end edit mode without giving anything back (asking first when there are unsaved changes). Ending
edit mode on every page change was tried: Find Parallels then reads the Version chooser, which can
still hold the previous page's version (the stale-chooser issue), so that issue goes first.

## P3 desktop: In the Manuscript Viewer, Exit Edit on a page with no transcription leaves what was typed on screen
Where: `desktop/result_dialog.py::ResultDialog._rd_cancel_edit`, `desktop/result_dialog.py::ResultDialog._rd_display_text`
Opened: 2026-12-22

On a page with no text (a metadata-only manuscript), Edit, type, then Exit Edit without saving:
`_rd_cancel_edit` gives back the empty copy through `_rd_display_text`, which does nothing for an
empty text, so the typed text stays on screen, read-only, as though it were the page's. Cancel did
the same before Exit Edit replaced it. Browse empties its pane. Found in review of the toggles and
Exit Edit change, from the code.

Fix sketch: when the copy is empty, empty the pane (`apply_line_numbered_text` with an empty text).

## P3 desktop: In the Manuscript Viewer, Exit Edit gives an edition or a translation back as if it were V0.8
Where: `desktop/result_dialog.py::ResultDialog._rd_cancel_edit`
Opened: 2026-12-22

The copy is plain text, and `_rd_cancel_edit` draws it through `_rd_display_text`, the V0.8 path:
outside a search an edition's own `*note*` loses its stars and shows as a red hit, and an English
translation's paragraphs are laid out right to left. Cancel did the same before Exit Edit replaced
it. Found in review of the toggles and Exit Edit change, from the code.

Fix sketch: draw the version shown when Edit was pressed again through `_rd_load_version_content`,
keeping the Version chooser, Cite and Find Parallels on that same version. A first attempt that
redrew it without moving the chooser left the chooser naming a saved draft or a sent correction
while the edition was on screen.
