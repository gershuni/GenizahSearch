# GenizahSearch Desktop - Post-Extraction Smoke Test Checklist

**Purpose:** Verify desktop app functionality after v7.9 module decomposition (Phases 67-71).
**Version:** v7.9 (desktop/ extraction milestone)
**Baseline:** pytest 1067 passed, 8 skipped

---

## Legend
- [ ] - Not tested
- [x] - Passed
- [!] - Failed / Needs fix
- [?] - Needs additional testing
- [~] - Skipped (reason noted)

---

# 1. Application Startup

- [ ] App launches without crash: `python genizah_app.py`
- [ ] Main window visible with all tabs (Search, Browse, Composition, Lists, Discoveries)
- [ ] No error dialogs on startup
- [ ] Status bar shows version and manuscript count
- [ ] No console tracebacks during startup
- [ ] Sidecars open from a folder with `#` in its path: run the app from a copy at e.g. `C:\Genizah#test\` with its `*_data` folders beside it (or set `GENIZAH_FJMS_DB_PATH` / `GENIZAH_BLAU_DB_PATH` to copies under such a folder); Browse shows FJMS, FGP and NLI data and the dictionaries, none "unavailable" (`shared/thread_local_db.py::sqlite_file_uri`)

# 2. Basic Search

*Exercises: genizah_app.py (search tab), desktop/result_dialog.py (ResultDialog)*

- [ ] Type a Hebrew query in the search field (e.g. "שלום")
- [ ] Execute search (Enter or button)
- [ ] Results appear in results table with shelfmarks, snippets, scores
- [ ] Click a result -- ResultDialog opens
- [ ] ResultDialog shows manuscript metadata, text, images
- [ ] Image loads in the ResultDialog viewer
- [ ] Close ResultDialog cleanly (no crash, no orphan windows)

# 3. Responsa / Tabular Query Builder

*Exercises: genizah_app.py (TabularQueryBuilderDialog -- remains in coordinator)*

- [ ] Switch to Responsa mode in search settings
- [ ] Open tabular query builder dialog
- [ ] Add a search term row, select field type
- [ ] Builder returns valid Responsa syntax to the search field
- [ ] Close builder dialog cleanly

# 4. Browse Navigation

*Exercises: desktop/viewers.py (ManuscriptViewerWidget, ZoomableScrollArea), desktop/image_loader.py (ImageLoaderThread)*

- [ ] Navigate to Browse tab
- [ ] Select a manuscript by shelfmark
- [ ] Manuscript images load in the viewer
- [ ] Page forward/backward using navigation controls
- [ ] Images update correctly on page change
- [ ] Extended info panel opens (metadata, transcription text)
- [ ] Image adjustment controls work (brightness/contrast sliders)
- [ ] Fullscreen image viewer opens and closes (FullscreenImageWindow)

# 5. Visual Similarity

*Exercises: desktop/vs_cache.py (DesktopVSCache, VSFetchThread, VSDownloadThread)*

> Note: If VS data is not available on your local machine, mark this section as [~] Skipped.

- [ ] Browse a manuscript with VS data available
- [ ] Open VS suggestions dialog from the browse view
- [ ] Suggestions display with partner thumbnails and metadata
- [ ] Click a suggestion -- navigates to partner manuscript
- [ ] Close VS dialog cleanly

# 6. Settings, Help & About Dialogs

*Exercises: genizah_app.py (SettingsDialog, HelpDialog, WhatsNewDialog -- remain in coordinator)*

- [ ] Settings dialog opens from menu/toolbar
- [ ] Settings changes are applied (e.g. language toggle, font size)
- [ ] Settings dialog closes cleanly
- [ ] Help dialog opens from menu/toolbar
- [ ] Help content renders correctly (Hebrew + English sections)
- [ ] Help dialog closes cleanly
- [ ] About / What's New dialog opens
- [ ] Version number and changelog display correctly
- [ ] About dialog closes cleanly

# 7. List Management

*Exercises: genizah_app.py (Lists tab, ListsTreeWidget)*

- [ ] Lists tab shows existing lists (or empty state)
- [ ] Create a new list
- [ ] Add a manuscript to the list (from search results or browse)
- [ ] Rename the list
- [ ] Delete the list
- [ ] Confirm deletion removes the list from the tree

# 8. Puzzle Window

*Exercises: desktop/puzzle.py (PuzzleCanvasWindow, PuzzleFragment, PuzzleToolbar, PuzzleLayerPanel, PuzzleFragmentSelector)*

- [ ] Open puzzle window via toolbar or menu
- [ ] Add a fragment by shelfmark using the fragment selector
- [ ] Fragment image loads on the canvas
- [ ] Drag fragment to reposition
- [ ] Rotate fragment using rotation controls
- [ ] Flip fragment (horizontal/vertical)
- [ ] Zoom in/out on canvas
- [ ] Layer ordering controls work (bring to front / send to back)
- [ ] Close puzzle window cleanly

# 9. Filter Dialogs

*Exercises: desktop/dialogs_filter.py (PreSearchFilterDialog, DomainFilterDialog, ExcludeDialog)*

- [ ] Open pre-search filter dialog before executing a search
- [ ] Filter options display correctly (domain, material, date range)
- [ ] Apply a filter and verify it affects search results
- [ ] Open domain filter dialog from search results
- [ ] Domain categories display with counts
- [ ] Apply domain filter and verify results narrow
- [ ] Open exclude dialog
- [ ] Exclude sources display (lists, pasted shelfmarks, imported files)
- [ ] Close all filter dialogs cleanly

# 10. Scholarly Dialogs

*Exercises: desktop/dialogs_scholarly.py (BibliographyDialog, CatalogDialog, MeasurementsDialog, CatalogRefsDialog)*

- [ ] Browse to a manuscript with FJMS enrichment data
- [ ] Open bibliography dialog -- references display correctly
- [ ] Open catalog dialog -- catalog description and metadata display
- [ ] Open measurements dialog -- physical dimensions display
- [ ] Open catalog references dialog -- cross-references display
- [ ] Close all scholarly dialogs cleanly

# 11. Research Data Update

*Exercises: desktop/data_update.py (DataUpdateRun, DataUpdateDialog, fetch_verified, install_verified). Needs Windows and the installed build: only there is an open database locked against replacement.*

Setup: make a prerelease on the GenizahSearch repository (for example tag `data-test`) whose `sidecar-versions.json` lists the real `data-latest` asset URLs with versions above the installed ones; give one entry a wrong `sha256` (64 zeros). Start the app with `GENIZAH_DATA_RELEASE_URL=https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-test`. The app log is under `%LOCALAPPDATA%\GenizahSearchPro`.

- [ ] At startup the "Data Update Available" question lists the files; answer Yes
- [ ] The progress window shows the current file, "N of M", the bar and MB done of MB total; the list shows each file's state
- [ ] The wrong-sha256 entry ends "Failed — The downloaded file's checksum does not match the update list"; the summary says "Some of the research data could not be updated", never "Update Complete"
- [ ] The other files show "Updated"; Browse a fragment with PGP / FJMS data at once (no restart) and it reads the new data
- [ ] No `*.tmp` file is left in `%LOCALAPPDATA%\GenizahSearchPro\data\<subdir>\`; the failed file's previous copy is still there and still opens
- [ ] Second run (bump the test manifest's versions again, restart): the files now installed in `%LOCALAPPDATA%` are replaced too (no "file is in use" — the connections were closed first, including the metadata manager's, GS-89)
- [ ] Cancel during a large download (fgp_transcriptions.db): the window says Cancelling..., then "The update was cancelled"; the partial `.tmp` is gone; the files finished before Cancel are kept and listed as Updated
- [ ] Pressing Escape or the window's X during a download cancels the same way; once the summary shows, Close closes it
- [ ] Close the app during a download: it exits cleanly (no crash dialog, no 0xC0000409)
- [ ] Unplug the network and restart: no question appears, and the log says "Data update check: FAILED", not "up to date"
- [ ] A Scholarly transcriptions search still works after the update (the editions index was resumed)

# 12. List Export

*Exercises: desktop/list_export.py through desktop/export_save.py::save_export*

- [ ] Create a list named `Notes: T-S 12/1 [draft]?` with two manuscripts; export it to Excel: the file opens, its sheet is named `Notes_ T-S 12_1 _draft__`, and the offered file name has no `: / ?`
- [ ] Export a list to Excel, open the file in Excel, export again to the same file: "File in use" asks; close Excel and choose Retry: the file is written
- [ ] Same with Word (.docx) and Save under another name: the second file is written beside the first
- [ ] Same with Cancel: nothing is written and no error shows
- [ ] Text → Save to File and JSON over a file held open (for example in Notepad++ with a lock, or read-only): the same question, or an error box with the reason -- never nothing
- [ ] Export to a folder you cannot write (for example `C:\Windows`): an "Export Error" box says why

# 13. My Library: Cancel as the Scan Ends

*Exercises: desktop/my_library_tab.py::_on_cancel_clicked, _apply_cancel_choice_after_scan*

- [ ] Add a small folder (a few files) to My Library; click Cancel while it indexes and leave the question open until the scan has finished (the progress bar is gone)
- [ ] Choose "Discard": no error, and the files indexed in that run are gone from the tree and from a LOCAL search
- [ ] Repeat and choose "Keep partial": no error, the files stay
- [ ] Cancel a long scan normally (answer at once): "Stopping…" shows, then the choice is applied

# 14. Small Export and Viewer Checks

- [ ] Search for a very long query (paste a paragraph) and Export: the offered file name is at most 80 characters and saves
- [ ] In the image viewer, right-click → Save Image As..., type a name without an extension and choose JPEG: a `.jpg` file is written and opens
- [ ] Save Image As... into a folder you cannot write (for example `C:\Windows`): a message says the image could not be saved

---

# Architecture After v7.9

The desktop app has been decomposed from a monolithic `genizah_app.py` into focused modules under `desktop/`. The import graph is strictly one-directional (no cycles).

| Module | Lines | Purpose |
|--------|------:|---------|
| `genizah_app.py` | 22,541 | GenizahGUI orchestrator, app chrome, small coordination helpers |
| `desktop/result_dialog.py` | 2,818 | ResultDialog and related UI |
| `desktop/puzzle.py` | 2,668 | PuzzleCanvasWindow and 4 supporting classes |
| `desktop/dialogs_filter.py` | 1,658 | PreSearchFilterDialog, DomainFilterDialog, ExcludeDialog |
| `desktop/dialogs_scholarly.py` | 1,311 | BibliographyDialog, CatalogDialog, MeasurementsDialog, CatalogRefsDialog |
| `desktop/viewers.py` | 1,228 | ZoomableScrollArea, FullscreenImageWindow, ManuscriptViewerWidget |
| `desktop/vs_cache.py` | 215 | DesktopVSCache, VSFetchThread, VSDownloadThread |
| `desktop/widgets.py` | 183 | ShelfmarkCompleter, ActionsHoverWidget, shared helpers |
| `desktop/title_helpers.py` | 168 | Title formatting utilities |
| `desktop/image_loader.py` | 135 | ImageLoaderThread |
| **Total desktop/** | **10,384** | |

**Re-exports in `genizah_app.py`** are intentional back-compat shims. All extracted classes are re-exported at their original import paths so that any external code referencing `from genizah_app import ResultDialog` (etc.) continues to work. These re-exports are removable after an external import audit confirms no consumers.

**Import graph:** All `desktop/` modules import only from `genizah_core`, `shared/`, standard library, and other `desktop/` modules (`gui_threads` became `desktop.gui_threads` on 2026-09-20). Zero back-edges to `genizah_app.py`.

---

*Checklist created: 2026-04-16*
*Covers the desktop extraction milestone (v7.9)*
