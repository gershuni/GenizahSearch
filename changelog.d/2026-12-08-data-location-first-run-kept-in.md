## [Unreleased] -- The first-run window says where the research data is kept (desktop, branch `claude/data-location-d3`)

The window that sets up the research data at first start now says where the data goes:

- **Kept in:** with the data's folder, and under it the free space of its drive ("Drive C: has
  93.8 GB free.");
- **Change...**, which runs the same questions as Settings → Data & Index → **Move to another
  drive...**, then restarts the program, which keeps the data in the new place. It is shown
  when the data can be moved (not with `GENIZAH_INDEX_DIR` or a portable copy);
- when the drive has too little room for what is ticked, the red line names the drive ("Not
  enough disk space on drive C: ...") and offers **Keep it on another drive...**, the same
  questions.

A download, a build or an install from files started in this window records the folder as
chosen (`data_location_confirmed` in the app's settings).
