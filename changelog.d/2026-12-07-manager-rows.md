## [Unreleased] -- Data Manager rows that do not flicker, a bar for every download, Yes as the restart default, and the databases one by one in the first-run window (desktop, branch `claude/manager-rows-1796635232`)

From the third clean-machine test of the installer without research data.

- **No flicker over the first row.** The Data Manager made every row's buttons anew on each
  progress tick, and a new cell widget shows at the table's top-left until Qt places it: Check and
  Remove flickered over the first row. A row's buttons are now made again only when they change,
  and the status cell's bar is updated in place (`desktop/data_manager.py`: `button_states`,
  `row_progress`, `_set_status`).
- **A bar for every download.** A database downloading, repaired or updated reads "Downloading
  NN%: x of y MB" over a thin bar, as the search index does; installed from a file, "Installing
  from the file: NN%". Before, its progress was only in a tooltip.
- **Yes is the default of the restart question** after data went in (`first_run_data.offer_restart`);
  on Windows it had settled on No.
- **The databases one by one, in the first-run window.** "Choose the databases one by one" shows
  each missing database's own tickbox under "Research databases (N)", which ticks or unticks them
  all and is partly ticked when some are; "Hide the list of databases" folds them away. It used to
  open the Data Manager, which was more than a list of tickboxes, and closing that left the first
  run (`desktop/first_run_data.py`: `Way.group`, `Way.children`, `toggle_databases`).
- **The window no longer says where the data comes from**: "It is downloaded once and checked
  before use."
