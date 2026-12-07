## [Unreleased] -- The first run in one window, and the Data Manager's rows (desktop, branch `claude/first-run-window-1796626682`)

From the first clean-machine test of the installer without research data, and mockups the owner
approved.

- **One window from the choice to the restart** (`desktop/first_run_data.py`). Two ways, each with
  its tickboxes shown only when it is chosen: download the index and the research data
  (recommended), or, on a slow connection, download the transcriptions and build the index here.
  The missing recommended databases are one tickbox; visual similarity is unticked. Download keeps
  the same window, not modal, with one bar for everything, the bytes, a time left once it can be
  told, each line's state, Hide and Cancel download; it ends with what is installed and Restart
  now / Restart later. Before, Download handed over to the full Data Manager, with no bar in it.
- **English | עברית in the window**: the main window's language button cannot be reached while it
  is open. The other language restarts the app in it, before anything is downloaded.
- **No What's New bar on a new installation**, behind the first-run window.
- **The Data Manager**: the index row shows "Downloading NN%: x of y GB" over a thin bar, also for
  a download the first-run window started (`IndexDownload.progressed`); Check says "Checking...",
  then "Checked just now: OK"; the buttons say Download; the Transcriptions row says it is only to
  build the index on this computer, and "Not needed" when the index is there; an installed row's
  Size is its size on disk; the summary names items plainly and says Installed for a new one.
