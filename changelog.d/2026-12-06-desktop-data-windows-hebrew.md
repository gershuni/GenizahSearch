## [Unreleased] -- The Data Manager and the research-data update window in Hebrew (desktop, branch `claude/desktop-data-windows-hebrew`)

- **Hebrew throughout.** The Data Manager's statuses, sources, actions, banners, column headers,
  item names and their tooltips, the update window's reasons and "Open Data Manager", and
  Settings' "Manage data...", "Install … data", "Version:" and data source names have Hebrew.
  Before, a Hebrew window showed English buttons beside Hebrew ones in the same row.
- **The Remove confirmation** is a template, translated before it is filled
  (`shared/data_catalog.py::REMOVE_TEMPLATES`). It used to build an English sentence that no
  translation could match.
- **Figures in order.** A size with its unit, a version, a file name with its version and the
  progress in MB sit in a left-to-right isolate in Hebrew (`desktop/data_wording.py::ltr`), so
  "2050.4 MB to download" no longer reads "MB to download 2050.4". English is unchanged.
- **Plain reasons for a failed download.** A dropped connection, a timeout or a refusal reads
  "the connection was lost", "the server did not answer in time" or "the server refused the
  download (HTTP n)" instead of the Python error; the error itself is in the log. A Remove that
  the operating system refuses no longer shows its error text and the file's path.

Closes both entries of the fragment `docs/open_issues.d/2026-12-06-desktop-data-windows-hebrew.md`
(the untranslated windows, P2; the raw error text, P3), deleted in this change.
