## [Unreleased] -- Export selected rows of a Shelfmark, Title or Catalog search; Excel sheet titles; Settings controls that did nothing; Hebrew strings (web, branch `claude/web-export-selection-settings`)

Deploy: code only.

### Fixed
- **"Export selected" exported every row of a Shelfmark (`#`), Title (`$`) or Catalog (`%`)
  search.** Those rows have no page uid, and the selection reached the Excel, Word and JSON
  exports as a list of uids: ticking three rows sent three empty uids, which named every row,
  and the file's name said nothing of it. A row is now named by its uid, else its manuscript,
  the same on the page and in the stored export (`web/export_state.py::export_row_key`,
  `selected_export_rows`). The parallels and Browse exports have no selection.
- **A list whose name holds `\ * ? : / [ ]` could not be exported to Excel**: Excel refuses
  those characters in a sheet title. The sheet now takes the name with each made `_`
  (`web/export_service.py::excel_sheet_title`).
- **Hebrew strings.** The Joins Lab's "{N} candidates added to ..." showed Hebrew readers a
  literal "N" (its value spelled the placeholder as a bare `N`). Three strings had no Hebrew:
  the print menu's tooltip while one-page printing is off (Browse), "Could not hide this
  finding" (Computed Identifications), and the Admin page's *Identification Reviews* tab.
  `tests/test_translation_placeholders.py` now checks that every value names its key's
  placeholders and that every literal `tr()` key in `web/` has an entry.

### Removed
- **Four controls on the web Settings page that nothing read**: *Results per page*, *Default
  search mode*, *Default word gap* and *Enable Lab Mode by default*. Each saved a value no page
  used; the Search page already remembers the last mode and gap used.
