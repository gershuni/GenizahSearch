## [Unreleased] -- The uninstaller finds the data on another drive (desktop, branch `claude/data-location-e`)

When the research data was moved to another drive, the uninstaller's offer to delete the
downloaded data counted only the profile folder, and the data on the other drive stayed behind
without a word. It now counts and deletes that drive's downloaded data too, in the same question,
which names the folder, but only when it can tell the folder holds this program's data in use: no
move is unfinished, the folder's marker carries the copy the program last recorded, and no
junction or link is on the way. Otherwise it leaves the folder alone and says that its data was
not checked and is kept; with nothing else to delete, it says that alone.

As before, the answer defaults to No, only the program's downloads and what it built from them are
deleted, and puzzles, My Library, lists and settings are kept, now with the files that let a new
installation find the data again.

Also: decision 0014 records how the desktop keeps its data in one folder that can move to another
drive; the architecture, data-lifecycle and environment-variable pages describe it.
