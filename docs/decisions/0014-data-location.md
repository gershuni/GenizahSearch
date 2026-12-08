# 0014 -- The desktop keeps its data in one folder, which the user can move to another drive

- **Status:** binding
- **Date:** 2026-12-08
- **Source:** the desktop data-location series (dev PRs (a) to (e), 2026-12-08), following
  [decision 0013](0013-thin-installer.md): with the data downloaded rather than installed, its
  size (about 10 GB with the indexes) lands on the profile's drive, often the smallest one.

## Decision

Everything the desktop program keeps for a user is in one folder, the **data folder**: the index
folder (`Index`: the search indexes, settings, lists, logs, caches and My Library), the downloaded
databases and corpus (`data`), the puzzle image cache (`cache\puzzle`) and the per-user saved
puzzles (`joins_data`). By default it is `%LOCALAPPDATA%\GenizahSearchPro`, as before; a user who
never chooses sees no difference, and nothing is moved. The user can choose another local drive,
and the four entries then move there together. Indexes and databases are never kept apart.

- **One module decides every path.** [shared/data_location.py](../../shared/data_location.py)
  gives `root()`, `index_dir()`, `data_dir()`, `cache_dir()`, `joins_dir()` and
  `owned_entries()`; no other code reads `LOCALAPPDATA` or joins the per-user folder by hand
  (`tests/test_data_location.py`). The base folder, `%LOCALAPPDATA%\GenizahSearchPro`, keeps what
  must be found before the data: the pointer, the move journal, the base lock, `update-floor.json`
  and `startup.log`.
- **The pointer says where the data is, and only the program reads it.** `location.txt` in the
  base folder (`key=value`, UTF-8 with a byte-order mark: `format`, `root`, `dataset_id`,
  `copy_id`, `unprotected`) is absent until the data is moved. Only `genizah_app.py` run as the
  program turns it on (`enable_pointer()`, once per process), so the web app, scripts and tests
  get the default paths whatever is on the machine. `GENIZAH_INDEX_DIR` and a portable
  `Genizah_Index` beside the program turn it off: such a copy never reads data from another drive,
  and Move is not offered.
- **A marker names the data in a folder.** `GenizahSearchPro-data.txt` in the data folder carries
  the data set (`dataset_id`), the copy of it (`copy_id`) and whether the copy is in use or being
  deleted. The pointer records both ids, so a copy left behind on another drive is an *older copy*
  and is never opened silently. The marker alone never authorises opening or deleting a folder.
- **The start gate opens nothing until the data is the right data.**
  [desktop/data_location_gate.py](../../desktop/data_location_gate.py) runs before anything is
  opened. A drive that is missing, an older copy, another data set, a folder other accounts can
  change, an unreadable pointer and an unfinished move each have their own question; the program
  never falls back to the default folder without asking (it would offer to download everything
  again). Before the gate, with the data not confirmed, nothing creates, opens or reads anything in
  the data folder (`Config.DATA_LOCATION_STATE`).
- **Only folders no other account can change.** The program reads pickles from the data folder,
  so it keeps the protection `%LOCALAPPDATA%` gives: a folder it creates gets an access list for
  the user, SYSTEM and Administrators only; a folder it adopts is checked in full; a junction or
  link on the way, or inside the entries, refuses it. A drive with no permissions (exFAT) is used
  only after "Use it anyway", recorded in the pointer. Network drives, FAT drives, folders the
  program cannot write to, paths too long for Windows and too little room are refused.
- **A move copies, checks, switches, then deletes.** Asked for in the program, it runs at the next
  start, before anything is opened ([desktop/data_move.py](../../desktop/data_move.py), its
  window [desktop/data_move_window.py](../../desktop/data_move_window.py)): a journal
  (`move.json`) and a manifest of every file copied let any interrupted move go on or be cancelled
  from where it stopped. Until the switch the old copy is the data; deleting it afterwards is a
  ticked box. A file changed since it was copied is kept and reported, never deleted. Two data sets
  are never merged, and a move never writes over anything. Three locks (base, data,
  compatibility) keep a second copy of the program, another account and an older version out.
- **Where the user chooses.** In Settings, Data, **Where the data is kept**: **Move to
  another drive...**. In the first-run window, before anything is downloaded: **Kept in:** with
  **Change...**, and **Keep it on another drive...** beside a lack of room. Before installing
  offline data pack files copied beside the program: **Install here**, **Change...** or **Later**.
  There, while nothing is downloaded yet, **Change...** only chooses the folder: its checks, then
  the restart, with no question about moving the settings and no word of the move afterwards
  (2026-12-08).
  In every "not enough disk space" message about a folder inside the data: **Move the data to
  another drive...**, naming the fixed drive with the most room when it has more. At the start
  gate: **Set up the data again somewhere else...**.
- **The uninstaller deletes on another drive only what it can identify.** Its offer to delete the
  downloaded data covers the other drive only when no move is unfinished, the pointer names a
  folder other than the base folder, that folder's marker carries the pointer's data set and copy
  and is in use, and no junction or link is on the way to its entries. Then it lists the same named
  entries as in the base folder, and the question names the folder. Otherwise it touches nothing
  there and says that the data was not checked and is kept. It never deletes the marker, the
  pointer, the locks, the saved puzzles, lists or settings, so a new installation finds the data
  again; the data folder itself is never removed, since the user's settings and lists stay in it.
- **The update list's floor stays behind.** `update-floor.json` in the base folder keeps the
  highest list sequence accepted on this computer, so a data folder set up afresh, adopted or
  moved back never lowers it (decision 0012).

## Why

A user whose profile drive is small had no room for the research data, and the only ways round
were developer settings (`GENIZAH_INDEX_DIR`, a portable folder beside the program), which moved
the indexes and left the databases behind. One
folder that moves whole keeps every path consistent, and one module deciding every path is what
makes a move safe. The checks are strict because the folder holds pickles the program loads at
start: a folder another account can change, or a link that leads elsewhere, would let someone
else's file run as the user. A move that copies before it deletes, with a journal, means a crash
or an unplugged drive can always be resumed or undone.

## Consequences

- The program can no longer assume its data is on the profile's drive: a start with the drive
  missing asks rather than starts.
- Login details and downloaded program updates are not part of the data folder and stay on the
  profile's drive.
- An older version (11.6.x) run after a move reads only the default folder; the compatibility lock
  keeps it out of a folder being moved.
- The access-list, drive-type and final-path checks call Windows; their tests run only on Windows
  and are part of the release's manual checks, with the uninstaller on a moved folder.

## Supersedes

Every hand-written `%LOCALAPPDATA%\GenizahSearchPro` path in the services, `Config` and the Data
Manager; the uninstaller's list of the base folder alone (decision 0013 keeps its list and its
safeguards).

## Enforced by

[tests/test_data_location.py](../../tests/test_data_location.py) (every path, and no other reader
of `LOCALAPPDATA`), [tests/test_data_location_pointer.py](../../tests/test_data_location_pointer.py)
(the pointer, the marker, the states, the access rule),
[tests/test_data_location_config.py](../../tests/test_data_location_config.py) and
[tests/test_data_location_before_gate.py](../../tests/test_data_location_before_gate.py) (nothing
opened before the gate), [tests/test_data_location_gate.py](../../tests/test_data_location_gate.py),
[tests/test_data_location_pick.py](../../tests/test_data_location_pick.py) (the folder checks),
[tests/test_data_move.py](../../tests/test_data_move.py) (the move, interrupted at every step),
[tests/test_data_move_window.py](../../tests/test_data_move_window.py),
[tests/test_data_move_ask.py](../../tests/test_data_move_ask.py),
[tests/test_data_location_box.py](../../tests/test_data_location_box.py),
[tests/test_first_run_data_qt.py](../../tests/test_first_run_data_qt.py) and
[tests/test_thin_bundle.py](../../tests/test_thin_bundle.py) (the uninstaller's identity check).
