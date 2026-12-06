## P2 desktop: The Data Manager and the update window are mostly English in Hebrew, and their mixed lines read out of order
Where: `desktop/data_manager.py` (statuses, sources, actions, banners, column headers "Data" and "Installed"), `shared/data_catalog.py` (`SPECS` labels and descriptions; `remove_confirmation`), `desktop/data_update.py` (5 reasons and "Open Data Manager"), `desktop/settings_dialogs.py` ("Manage data...", "Install {label} data", "Version:")
Opened: 2026-12-06

Seen on Windows at 100, 150 and 200 % in Hebrew. Each string goes through `tr()`, but
`shared/genizah_translations.py` has no Hebrew for 34 of the 45 in `desktop/data_manager.py`
(Installed, Not installed, Damaged, Check, Repair, "Install {label} data", "Build from
Transcriptions.txt", "Update all", "{mb} to download", the banners, ...), 5 in
`desktop/data_update.py`, and "Manage data..." and "Install {label} data" in Settings. The item
labels (PGP documents, FJMS enrichment, ...) and their tooltips are English too. A Hebrew window
shows Hebrew buttons ("עדכן", "הסר", "בדוק עדכונים") beside English ones in the same row.

Two cannot be fixed by adding a translation:
- `data_catalog.remove_confirmation` builds its English sentence with an f-string and the dialog
  passes the result to `tr()`, so no key ever matches. It needs templates
  ("Remove the downloaded version {version} of {label}; ...") translated before they are filled.
- English text in a right-to-left window is laid out right to left: "2050.4 MB to download"
  shows as "MB to download 2050.4", "0.0 MB / 163.3 MB to download" as "MB / 163.3 MB to download
  0.0", and "Manage data..." as "...Manage data". With Hebrew strings this goes away for the
  words; the numbers and units still need a left-to-right isolate (U+2066 ... U+2069) or a Hebrew
  word order.

Fix sketch: add the Hebrew strings (wording to approve), turn `remove_confirmation` into a
template, and keep "MB" figures in an LTR isolate. A test can list every `tr()` literal in these
modules that has no entry in `TRANSLATIONS`.

## P3 desktop: A failed download or a refused Remove shows the raw Python error text
Where: `desktop/data_update.py::_fetch_verified` ("Network error: {detail}", "The download stopped: {detail}"), `desktop/data_manager.py::DataManagerDialog.remove` (the in-use warning)
Opened: 2026-12-06

Measured on Windows with a connection reset in the middle of a download. The update window's
line for the file reads: `pgp.db 2.0.0: Failed — The download stopped: ("Connection broken:
ConnectionResetError(10054, 'An existing connection was forcibly closed by the remote host',
None, 10054, None)", ConnectionResetError(10054, ...)) Not updated; version 1.0.0 stays in
use.` In Hebrew the same English repr sits inside the Hebrew sentence and its parentheses are
mirrored. A read timeout reads `HTTPConnectionPool(host='...', port=...): Read timed out.`
Removing a file another program holds shows "The file is in use. Restart the app and remove it
again." followed by `[WinError 32] ...` and the file's full path with doubled backslashes.

The summary is truthful (failed, the old version stays); only the reason is unreadable. Fix
sketch: map `requests` errors to a few sentences (the connection was lost; the server did not
answer in time; the server refused: HTTP n), keep the exception in the log, and drop the OS
text from the in-use warning.
