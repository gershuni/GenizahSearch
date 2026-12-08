## [Unreleased] -- Nothing touches a data folder that is not ready before the start gate (desktop, branch `claude/data-location-b2`)

The next step toward keeping the desktop's data on another drive. `Config` now decides the data
folder first, in this order: `GENIZAH_INDEX_DIR`, the portable folder beside the program (both
turn the pointer off for the whole process), the folder the pointer names, the legacy folder,
`%LOCALAPPDATA%`. It reads the folder's state once, at import (`Config.DATA_LOCATION_STATE`).

When that state is not `ok` (a missing drive, a folder without this data set's marker), nothing
under the folder is created, opened or read before the start gate, and importing raises nothing:
the log goes to `startup.log` in the program's per-user folder (or nowhere if that cannot be
written), the Lab log is silent, the language is Setup's, the telemetry consent is not read, and a
crash goes to the per-user folder. Pickles (`lang.pkl`, `config.pkl`) are opened only when the
folder's marker, read again just before, still names this data set.

Two changes apply to every start. The native-crash capture (`faulthandler_dump.txt`) starts only
after the program holds its data folder, so a second copy that says "already running" no longer
truncates the running copy's file. And `Reports` no longer stops the program when neither the
Documents folder nor the fallback can be created.

Nothing enables the pointer yet, so for everyone else the paths are as before.
