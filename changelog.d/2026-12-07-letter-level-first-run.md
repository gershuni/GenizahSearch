## [Unreleased] -- The letter-level index in the first-run window, and a question when it is missing (desktop, branch `claude/letter-level-first-run-1796656422`)

The second half of the approved letter-level design (2026-12-07 boards).

- **First-run window:** "Letter-level search index" is offered ticked under the search index,
  with "Fast parallels in Composition Search". The MiDRASH transcriptions file's line says which
  index is built from it when one is left out ("the letter-level index", "both indexes"), or that
  both are downloaded. Downloaded, it comes in its own download beside the search index's, with
  its line in the progress list; left out, it is built here once the download has ended, after the
  search index's build when there is one (one build at a time). The letter-level index alone
  missing never opens this window.
- **When it is missing** (`desktop/passage_offer.py`): at startup, and whenever letter-level search
  is picked without its index, one question offers **Download (N GB)** (the default), **Build here
  instead** (downloading the transcriptions first when they are not here) or **Later**, with
  **Do not ask again** at startup. It replaces the old build-only box, and the silent switch back
  to chunk search when there was no transcriptions file. The download shows a window of its own
  with its figures and Cancel.
- **Settings → Data & Index:** the letter-level row has **Download...** (the Data Manager at its
  row) beside Build / Rebuild.
- The letter-level index is now recommended (`shared/data_catalog.py`), so the release check
  (`check_thin_bundle.py --online`) expects the list to offer it.
- The first-run window fits its height one event pass later when a line of items the list does
  not offer is shown; its test waits for the fit to settle instead of a fixed three passes.
