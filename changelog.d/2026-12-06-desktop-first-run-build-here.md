## [Unreleased] -- First run: build the search index here instead of downloading it (desktop, branch `claude/first-run-build-here`)

The search index is most of what a new installation downloads. On a slow connection the first-run
box now offers to download the transcriptions instead, which are much smaller, and build the index
on this computer.

- **Two ways in the index's row** (`desktop/first_run_data.py`): when the index is missing and the
  signed update list offers both it and the transcriptions (`Transcriptions.txt`, CC BY), the
  index's row has **Download the search index (N MB)** (chosen) and **Slow connection? Download
  the transcriptions (N MB) and build the index on this computer**, with a line saying the build
  starts when the download ends, takes a while and keeps the processor busy. Both sizes come from
  the list's offers. The transcriptions then have no row of their own. With the transcriptions
  already on this computer the box is as before (and **Build from Transcriptions.txt** when the
  list cannot be used).
- **Download follows the choice:** with "build here" it installs the ticked databases and the
  transcriptions, and no index. The button's size, the "In all" line and the index row's sizes
  count the transcriptions' download, and the index that will be built at its size on disk. The
  disk check counts that space too, on the index's volume, with the index download's margin.
- **The build starts when the transcriptions are installed:** the window's own build, as **Build
  from Transcriptions.txt** starts it (its confirmation, then the progress bar at the top of the
  window). The restart question still comes only when a database that was missing was installed
  (the transcriptions alone do not ask it), and it comes after the build has started.
- Hebrew for the new strings.
