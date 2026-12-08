## [Unreleased] -- At the start, set the research data up again somewhere else (desktop, branch `claude/data-location-d1`)

When the program cannot open its research data at the start (the drive is not connected, the
folder holds an older copy or other data, other accounts can change it, or the record of where the
data is kept cannot be read), the dialog now also offers **Set up the data again somewhere
else...**:

- The folder is checked as for a move: a network drive, a FAT drive, a folder the program cannot
  write to, or one inside the base folder or inside the data still found is refused with the
  reason. A removable or exFAT drive is a warning that can be accepted.
- A folder that already holds research data is offered as it is.
- Otherwise, after a confirmation that the lists, puzzles and settings kept with the old data are
  not in the new folder, the program makes the folder (private to the user), restarts, and the
  first-run window offers the download.
- The folder the data was kept in may be used again once it holds nothing (a drive that came back
  empty).

Also: on a drive without permissions (exFAT), a folder chosen at the start that the access check
refuses can be used anyway, after a warning; the choice is recorded. A junction or link in it is
still refused.
