## [Unreleased] -- The first run gets its research data through the Data Manager (desktop, branch `claude/thin-installer-first-run`)

The app half of an installer that carries no research data: a new installation's first start
offers the search index and the research databases, and the Data Manager downloads them.

- **First-run box** (`desktop/first_run_data.py`), where the startup's "no search index" question
  was: shown when the search index or a recommended database has no file on this computer (file
  checks only; an upgraded installation keeps the copies an earlier version left, and sees no
  question). It reads the signed update list in the background, then lists every missing item
  with a checkbox, its download size and its size on disk: the search index and every database
  the installer used to carry are ticked, visual similarity and the transcriptions corpus are not.
  **Download (N MB)** follows the ticks and is off when nothing is ticked or the disk is short;
  **Choose in the Data Manager...**; **Later**. "Do not ask again" only when the search index is
  there. A list that cannot be used says why in the Data Manager's words, with **Build from
  Transcriptions.txt** (when the file is here), **Try again** and **Later**. Download opens the
  Data Manager with the list already read and installs the ticked items there (one run for the
  databases, the index's own download); when a database that was missing is installed, the app
  offers to restart, since Catalog mode, the PGP tags list and the title translations read their
  data only at start.
- **The startup check offers updates only.** A database with no file is no longer offered at
  every start; a file that is there but damaged or of another schema still is, and a copy without
  a version of its own reads "installed (version unknown) → X".
- **One read of the update list serves for ten minutes** (the first-run box, the Data Manager and
  the startup check share one GitHub API call; "Check for updates" and "Try again" read anew).
- **Settings → Data & Index** lists every recommended database, each missing one with its
  "Install … data" button (one loop instead of three hand-written rows).
- **Source column and Remove:** in the installed app a copy in the program's folder reads "from an
  earlier version of the app" (run from source: "in the program folder"), and Remove names "the
  copy an earlier version of the app left" instead of "the version it came with".
- **Windows certificate store for the data downloads:** the list read and the downloads go
  through a `requests` session that verifies with the system's certificate store (`truststore`,
  now in `requirements-desktop.txt`; `shared/data_http.py`), so they work behind an institution's
  TLS inspection. Only those requests; the rest of the process is unchanged. Without `truststore`
  the session is a plain one.
- Hebrew for every new string, and for the search index download's own messages, which had none.
