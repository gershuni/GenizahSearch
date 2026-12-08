## [Unreleased] -- Move the research data to another drive from Settings (desktop, branch `claude/data-location-c4`)

Settings, Data & Index, **Where the data is kept** has **Move to another drive...**, with two lines:
the indexes, databases, settings, lists and My Library move together; login details and
downloaded program updates are not moved and stay on the profile folder's drive.

- The folder is checked before anything is asked: a network drive, a FAT drive, a folder the
  program cannot write to, a folder inside the data or around it, a path too long for Windows, or
  too little room is refused with the reason, and another folder can be chosen. A removable drive
  or an exFAT drive is a warning that can be accepted.
- A folder that already holds an older copy of this data can be used as it is, or that copy can be
  deleted (after its own question) and the data moved there. A folder that holds other data can be
  used, never deleted. Two sets of data are never merged.
- The confirmation names the size, both folders and the free space, with a ticked box that deletes
  the old copy once the new one is checked. **Move and restart** closes the program; the move runs
  as it starts again, in the move's window, and Cancel leaves everything where it was until the
  switch.
- Nothing is written while the program runs: the move is recorded only as the program exits, after
  the session is saved, and not at all if the close is cancelled.
- The button is not shown when a folder was given to the program (`GENIZAH_INDEX_DIR`, a portable
  copy).

Also: the "Later" and "Rebuild when I exit" answers to the index rebuild offer name the index, not
its folder, so a move does not ask again (an answer recorded by an earlier version is still read);
a saved export folder inside the data being moved is forgotten, so the next export starts in
Documents.
