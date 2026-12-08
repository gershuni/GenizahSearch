## [Unreleased] -- The start gate: the desktop checks its data folder, and takes three locks, before it opens anything (desktop, branch `claude/data-location-b3`)

The next step toward keeping the desktop's data on another drive. The installed program now reads
the record of where its data is kept (`location.txt` in its per-user folder) as it starts, and a
start gate decides, before any window, whether the data may be opened:

- **The data folder is ready:** the program goes on as before.
- **It is missing** (a drive that is not connected, a folder that is not there or does not hold the
  program's data): a dialog says where the data is kept, and offers Retry, Choose the folder...
  (the same data under another drive letter), and Quit.
- **It holds an older copy** of the data, **other data**, or **can be changed by other accounts**
  on the computer, or **the record cannot be read**: the dialog says so. An older copy or other
  data can be used explicitly; a copy that was being deleted is never offered.
- **A move has not finished:** this version cannot finish it, and says so.

A folder is used only after it passes the access check (no junction or link, and no other
account can change it), and the program then starts again to read it from the start.

Three locks keep one copy of the program on one data set: one per user (`location.lock`), one per
data folder (`GenizahSearchPro.lock`, so two accounts pointed at one folder exclude each other),
and the index folder's `app.lock`, which older versions take. The default data folder gets its
marker (`GenizahSearchPro-data.txt`, the data set's ids) at its first start after this change.
`--self-test-data-location` runs the real start with every dialog answered Quit, for the
packaging smoke.

Nothing writes the record yet except the gate's own answers, so for everyone the data stays where
it is. A portable copy or `GENIZAH_INDEX_DIR` behaves as before.
