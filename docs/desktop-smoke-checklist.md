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

# 11. Research Data Update and the Data Manager

*Exercises: desktop/data_update.py (DataUpdateRun, DataUpdateDialog, fetch_verified, install_verified), desktop/data_manager.py, the signed list (shared/data_manifest.py, shared/data_signing.py). Needs Windows and the installed build: only there is an open database locked against replacement. Needs a build with the real public keys pinned in shared/data_signing_keys.py.*

Setup: on the publisher's machine, build a test generation for a prerelease (for example tag `data-test`): `python scripts/build_data_manifest.py --sidecars <dir> --out <out> --tag data-test --previous <the last signed list>` with versions above the installed ones; sign it (`scripts/sign_data_manifest.py`); publish it (`scripts/publish_data_release.py --dir <out> --tag data-test`). For the failure case, build a second folder whose list gives one entry a wrong `sha256` (64 zeros), sign and publish it. Start the app with `GENIZAH_DATA_RELEASE_URL=https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-test`. The app log is under `%LOCALAPPDATA%\GenizahSearchPro`.

- [ ] At startup the "Data Update Available" question lists the files with Yes / Open Data Manager / No; answer Yes
- [ ] The progress window shows the current file, "N of M", the bar and MB done of MB total; the list shows each file's state
- [ ] The wrong-sha256 entry ends "Failed — The downloaded file's checksum does not match the update list"; the summary says "Some of the research data could not be updated", never "Update Complete"
- [ ] The other files show "Updated"; Browse a fragment with PGP / FJMS data at once (no restart) and it reads the new data
- [ ] No `*.tmp` file is left in `%LOCALAPPDATA%\GenizahSearchPro\data\<subdir>\`; the failed file's previous copy is still there and still opens
- [ ] `%LOCALAPPDATA%\GenizahSearchPro\data\data_manager_state.json` holds the list's sequence and each installed file's version
- [ ] Second run (a newer test list, restart): the files now installed in `%LOCALAPPDATA%` are replaced too (no "file is in use" — the connections were closed first, including the metadata manager's, GS-89)
- [ ] Cancel during a large download (fgp_transcriptions.db): the window says Cancelling..., then "The update was cancelled"; the partial `.tmp` is gone; the files finished before Cancel are kept and listed as Updated
- [ ] Pressing Escape or the window's X during a download cancels the same way; once the summary shows, Close closes it
- [ ] Close the app during a download: it exits cleanly (no crash dialog, no 0xC0000409)
- [ ] Unplug the network and restart: no question appears, and the log says "Data update check: FAILED", not "up to date"
- [ ] Settings → Data → Manage data...: one row per database and the search index, each with its version, source (bundled / downloaded / built here / missing), size and status; the banner says the list is verified
- [ ] A missing database reads "Not installed" with a "Download" button; installing it shows Waiting / Downloading NN% / Verifying, then Installed (downloaded); the summary names it plainly ("PGP documents 1.1.0: Installed")
- [ ] Remove on a downloaded copy: the confirmation names the downloaded version and the bundled one; afterwards the row shows the bundled copy again
- [ ] Check on a row runs without freezing the window: "Checking...", then "Checked just now: OK" (or the problem); an installed row's Size is its size on disk only
- [ ] The Transcriptions row says it is only to build the index on this computer, and reads "Not needed: the index is installed" when the index is there
- [ ] While the index downloads, its row reads "Downloading NN%: x of y GB" over a thin bar; a database downloading (Download, Repair, Update) reads "Downloading NN%: x of y MB" over a bar too, and no button flickers over the first row while it runs
- [ ] The restart question after data went in has Yes as its default (Enter restarts)
- [ ] Publish a list signed with a key that is not pinned (or point the app at a release without a signed list): the banner says the list could not be verified (or is unavailable), nothing is offered, and the installed data stays in use
- [ ] A Scholarly transcriptions search still works after the update (the editions index was resumed)

Search index download (a test list naming a `main-index` packaged with `scripts/build_index_package.py`):

- [ ] Rename the index folder away and start the app: Search and Analyze are disabled with the reason in their tooltip, the bar at the top says there is no search index, and the question offers Download... / Build from Transcriptions.txt / Later
- [ ] Download...: the Data Manager opens at the search index row; its Download shows the bar "Downloading the search index: NN% (x of y GB)", then Unpacking, then Checking; Search works when it ends and the row reads downloaded, with its build date
- [ ] Unplug the network mid-download, plug it in, Download again: it resumes (the log shows a Range request; the parts in `<INDEX_DIR>\downloads` are kept)
- [ ] With an index installed, Repair downloads again while searching keeps working; start a long search before it ends: the bar says the new index takes over when the search ends, and it does
- [ ] With an index built on this computer (its row says "built on this computer", "with the V0.7 transcriptions" when `AllGenizah_OLD.txt` was beside the program), Repair first asks "Replace the search index?" with *Keep the one built here* the default; keeping it downloads nothing. In Hebrew the question and its buttons are in Hebrew. Ticking the index's repair in the window that installs from a folder or zip file asks the same; keeping it unticks the row
- [ ] During a download (or while it waits for a search to end), Settings → Build / Rebuild Index says the index is being downloaded and starts nothing; the index row's Cancel download stops it
- [ ] Close the app during the download: it exits at once, cleanly; the next start leaves no `tantivy_db.download` folder and the index you had still opens
- [ ] Settings → Build / Rebuild Index still works (the local build), and writes `tantivy_db\index_provenance.json`

Letter-level index download (a test list naming a `letter-level-index` packaged with `scripts/build_passage_package.py`):

- [ ] Data Manager: the Letter-level index row reads Not installed with its download size; Download shows "Downloading NN%: x of y GB" over a bar, then Unpacking, Checking, "Putting it in place"; then "The letter-level index is installed.", the row reads downloaded with its version and size, and letter-level search works at once, without a restart
- [ ] With a letter-level search running when the download reaches "Putting it in place": the index is replaced once the search has ended, and the search's results are complete
- [ ] With a letter-level index built here, the row reads built here and offers Repair and Build from Transcriptions.txt; Repair replaces it with the downloaded one
- [ ] During the download, Settings → Build / Rebuild of the letter-level index says it is being downloaded and starts nothing; the row's Cancel download stops it (the parts stay in `<INDEX_DIR>\passage_index\downloads`); Download again resumes
- [ ] Close the app during the download: it waits a moment, then exits; the next start opens the index you had and leaves no `passage_index.download` folder
- [ ] From a folder or zip file... with the `letter-level` pack: the row is ticked, Install shows its bar, and letter-level search works when it ends, without the restart question
- [ ] Fresh Windows user: the first-run window lists "Letter-level search index" ticked under the search index, with "Fast parallels in Parallels Search"; the transcriptions' line reads "Not needed: both indexes will be downloaded..."; Download installs both, and the end says "Letter-level search works now."
- [ ] Untick the letter-level index and tick the transcriptions: the line reads "Recommended: the letter-level index will be built from it on this computer (about 10 minutes)", highlighted; after the download the letter-level build starts (its own window). Untick both indexes: "Recommended: both indexes...", and the letter-level build starts only when the search index's build has ended
- [ ] With the search index here and no letter-level index, start the app: no first-run window, the question "Letter-level search needs its index" with Download (default), Build here instead, Later and Do not ask again; Download shows its own window with the figures and Cancel, and letter-level search works when it ends. Pick letter-level search in Parallels Search without the index: the same question, without Do not ask again
- [ ] Without Transcriptions.txt, Build here instead downloads the transcriptions first (the update window), then the build starts; Settings → Indexes: the letter-level row has Download... (the Data Manager at its row) beside Build / Rebuild

An installer without research data (`docs/decisions/0013-thin-installer.md`). Each release, before the real one: on the `data-test` prerelease, from a clean Windows machine (a new user account, nothing under `%LOCALAPPDATA%\GenizahSearchPro`).

- [ ] `shared/data_signing_keys.py` pins two keys; `MIN_MANIFEST_SEQUENCE` equals the newest published list; `tests/fixtures/data_manifest_latest.json` is refreshed
- [ ] `python scripts/check_thin_bundle.py --online` passes for this version (every recommended artifact offered, the index compatible, the offline data pack `offline-<seq>` of that list published with every file of its index and databases sets); with `--release-url` for the `data-test` prerelease first
- [ ] `dist\GenizahSearchPro` holds no research database (`python scripts/check_thin_bundle.py --dist`; `build_app.bat` and the `.iss` run it too)
- [ ] The installer's last page says the program downloads its search index and research data at first start (English and Hebrew)
- [ ] Fresh Windows user: the first-run window (no What's New bar behind it), one panel: Indexes (the search index ticked; the MiDRASH transcriptions file unticked, "Not needed") and Research data; Download → the same window shows one bar, the bytes, a time left and each line's state; Hide, then it comes back when done; "The research data is installed", Restart now → Catalog mode works
- [ ] The first-run window has no empty space between the panel and the buttons, in English and Hebrew; opening the databases' list makes it taller, hiding the list makes it shorter again, and the "No internet on this computer?" page fits too
- [ ] In the first-run window, "choose one by one" on the databases' line shows each database's own tickbox under "Research databases (N)"; untick one: the databases' tickbox is partly ticked and Download drops by its size; click that tickbox: all ticked again; "hide the list" folds them away, the ticks kept
- [ ] The first-run window's English | עברית: the other language restarts the app in it, before anything is downloaded
- [ ] In the first-run window, "No internet on this computer?": a page with the three steps (the Releases address in step 1) and the tip about the installer, in English and Hebrew (plural throughout); Back returns to the choice; "Choose the folder..." then Cancel in the picker, and "Build from Transcriptions.txt" then No: the window stays. After Later, the bar under the tabs says there is no search index yet, with "Set up the research data...", which opens the window again
- [ ] Settings → Data: Where the data is kept, Research data with its status lines and Manage data..., the image cache with Clear image cache and its limit (1024 MB; 0 reads "No limit"); no row per database and no Zenodo button. Settings → Indexes: the indexes built on this computer, each with what it is for
- [ ] Settings has six tabs, in English and Hebrew: General / Display / Search / Data / Indexes / About (כללי / תצוגה / חיפוש / נתונים / אינדקסים / אודות); at 1366x768 and 150 % OK and Cancel stay on the screen and each tab scrolls
- [ ] The ⚙ beside the search box opens Settings at Search; change Extended's ×, OK: the search bar shows the new ×; change it again, Cancel: the next opening shows the saved value
- [ ] Search → Defaults: set Search mode Responsa and the Parallels method Chunk, OK; Restore State Never, restart: Search opens on Responsa and Parallels Search on chunk (with the letter-level index installed). Restore State Always with a saved search: the saved mode wins. New on Search keeps Responsa
- [ ] Search: Variants Levels / Slider: Slider shows the slider in the Variant default row, and after OK the search bar shows the slider; Advanced variant settings... opens the rest, its Cancel puts back a change, its OK keeps it for Settings' OK. The window opens about half as tall as with the variant settings on the tab
- [ ] General → Restore default settings...: No changes nothing; Yes puts the menu on tabs, the text sizes to normal, the Search defaults and variants back, the cache limit to 1024 MB, and keeps the language, telemetry and custom pairs; Cancel then puts everything back
- [ ] Search: each Parallels row has a "?" with every choice and a tooltip; "על פי השימוש האחרון" has its own; no "(ברירת מחדל)" in the letter-level choices (Settings, Parallels Search, the website)
- [ ] Search → Advanced variant settings... → Pairs at each level...: Basic, Extended and Maximum, six pairs each; "… 24 more" opens the rest; with the slider ticked, one list of the slider's count; 2↔1 beside רי=ה
- [ ] Display: untick the side menu's names (side menu showing): icons only at once; A+ changes Browse's transcription at once; Cancel puts both back. Browse's # Lines, then Settings: the box follows
- [ ] General → "Questions answered “Do not ask again”": after ticking it in the letter-level offer, 1 and Ask again; Ask again: 0, and the offer comes back at the next start
- [ ] The installer's last page has no "Download Transcriptions File" tick
- [ ] Cancel download in the first-run window: "The download was cancelled", what was installed stays
- [ ] Fresh Windows user, the search index unticked and the MiDRASH transcriptions file ticked (English and Hebrew): the transcriptions' line is highlighted, "Recommended: the search index will be built from it"; the panel's line gives what it downloads and the size on disk once built; Download fetches the databases and the transcriptions, no index; then "Start indexing?", the build's bar, and the window's last stage says the index is being built (no restart offer); Search works when the build ends
- [ ] Upgrade over the previous installer: no first-run box, the old databases are still read, the Data Manager labels them "from an earlier version"
- [ ] Uninstall (English, then Hebrew): the question names the size of the downloaded data and defaults to No; No keeps everything under `%LOCALAPPDATA%\GenizahSearchPro`; Yes removes the `data\<dir>\` databases, `Index\tantivy_db`, `browse_map.pkl`, `downloads\`, `passage_index` and `Editions`, and keeps `joins_data\`, `Index\LocalIndex`, `lists.pkl`, `config.pkl`, `genizah.log`, `images_cache` and `data\data_manager_state.json`
- [ ] A silent uninstall (`unins000.exe /VERYSILENT`) asks nothing and deletes no downloaded data
- [ ] Uninstall from a standard account (an administrator types the password): no question about the data, and nothing is deleted, neither the standard user's data nor the administrator's
- [ ] The Hebrew question shows the size as `(1.4 GB)`, with no boxes around it
- [ ] Setup in Hebrew on a fresh account: the first start, the first-run box included, is in Hebrew; Setup in English: English. Switch the language in the app, then run Setup again in the other language: the app keeps the language chosen
- [ ] A build with `GENIZAH_DEV_THIN_BUILD=1` runs without data and shows its screens; `build_app.bat` then refuses it (`NOT_FOR_RELEASE.txt`), and so does compiling the `.iss`

The offline data pack (`scripts/build_offline_pack.py`; `shared/offline_pack.py`, `desktop/offline_pack.py`). With the files of the published `offline-<seq>` release (real sizes: up to 2,000 MiB each), on a Windows machine with the network turned off.

- [ ] Data Manager → **From a folder or zip file...** → **A folder...** → the folder holding the pack files: the window lists each item (complete, incomplete with the file that holds the rest, not for this version, installed version is newer, not in these files), the complete ones ticked except a repair; Install shows "Installing … from the file" on each row and the index's bar; the summary, then the restart question; Search, Catalog mode and the PGP tags list work after the restart
- [ ] The same with only the databases file chosen: the index reads "not in these files" and the databases install
- [ ] A pack file damaged on purpose (one byte changed in the middle with a hex editor): that item reads "The file could not be read: … Bad CRC-32 …", the others install, the installed copy of that item is unchanged
- [ ] A pack of an older list than this computer has accepted: refused ("older than one already accepted"), nothing installed
- [ ] Hebrew: the window, its rows and the file names read in order (file names and versions left to right)
- [ ] First-run box with the network off: **No internet on this computer?** shows at once (not after the list read gives up)
- [ ] **A zip file...** with a zip of that folder (made with Windows' "Send to › Compressed folder"): "Unpacking … This takes a few minutes.", then the same list; after Install and Close, `data\offline-unpack` is gone
- [ ] **A folder...** with a folder holding no pack files: the window says it holds no GenizahSearch data pack files
- [ ] Setup run from a folder (or USB drive) holding the installer and the pack files, network off: `{app}\data-packs\` holds the pack files; the first start installs them with no click, showing progress, then asks to restart; no first-run box afterwards. then the copied files are gone from `{app}\data-packs\` (Setup makes that folder writable for users)
- [ ] The same with a pack signed by another key, or one of its files missing: the window names the problem (or installs what is complete), then the first-run box offers what is still missing
- [ ] Setup run from a folder without pack files installs as before (no error); an in-app update (`/VERYSILENT`) copies nothing
- [ ] Uninstall removes `{app}\data-packs\`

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
