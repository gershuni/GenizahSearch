## [Unreleased] -- Browse by Identification and Pick from the shelf: the best text there is, and whose it is (web, branch `claude/web-best-text`)

As in the desktop app.

### Changed

- **The words beside each manuscript in the list** are the beginning of the text its page opens on: a PGP or
  FGP edition, else MiDRASH-Dicta, else MiDRASH-v0.8 (`shared/best_text.py`). They were MiDRASH-v0.8's in
  every row. The name stands at the end of the line, and its tooltip says whose edition it is; a phone
  names the editions alone.
- **The Excel file** has the same text, a "Source" column beside it ("PGP edition (S. D. Goitein)"), and
  the credits of the texts that are in it; it credited MiDRASH alone
  (`web/export_service.py::manuscripts_excel`).
- **Pick from the shelf** shows the same text, with whose it is over each page in the details and in the
  tooltip of the table's snippet. A manuscript that only an edition has text for shows that text.
- Help says so for both apps (`shared/help/60-catalog.md`): the name at the end of the opening words was
  explained for the desktop alone; the Excel file's source is named.
