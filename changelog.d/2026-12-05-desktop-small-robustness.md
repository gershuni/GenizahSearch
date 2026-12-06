## [Unreleased] -- Desktop: shorter default export names, Save Image As that says when it fails, hotfix versions (desktop, branch `claude/desktop-data-update-exports`)

- **The default export file name is at most 80 characters** and never a Windows device name such as `CON` or `COM1`. It used to be the whole search query, however long.
- **The viewer's "Save Image As..." adds the chosen format's extension** when none was typed. It says so when the image could not be saved; before, nothing happened.
- **The update check reads `11.6.1-hotfix` as newer than `11.6.1`**, not older. A release tag that is no version is reported as an error.
- Code: `genizah_app.py::_sanitize_filename` (through `desktop/export_save.py::safe_file_stem`), `desktop/viewers.py::image_save_path`, `desktop/gui_threads.py::UpdateCheckerThread`. Tests: `tests/test_desktop_small_robustness.py`.
