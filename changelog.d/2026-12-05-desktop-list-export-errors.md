## [Unreleased] -- Desktop: list export no longer fails silently (desktop, branch `claude/desktop-data-update-exports`)

- **A list named with `: / \ [ ] * ?` exports to Excel.** The sheet title is cleaned (Excel refuses those characters, and openpyxl raised an error the user never saw). The offered file name is cleaned for Windows too.
- **Re-exporting over a file still open in Excel or Word asks** Retry / Save under another name / Cancel, like every other desktop export (`desktop/export_save.py::save_export`). It used to do nothing.
- **Any other failure, building or writing the file, shows an "Export Error" box with the reason.** The app's error handler only logs, so the user used to click Export and see nothing happen.
- Code: `desktop/list_export.py` (new; the Lists tab's text, JSON, Excel and Word export, moved out of `genizah_app.py`). Tests: `tests/test_list_export.py`. Hand checks: `docs/desktop-smoke-checklist.md` section 12.
