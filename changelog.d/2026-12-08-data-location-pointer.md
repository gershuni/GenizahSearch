## [Unreleased] -- The data-location pointer, marker and state, not yet switched on (desktop, branch `claude/loving-keller-rgidi1`)

The next step toward keeping the desktop's data on another drive. `shared/data_location.py`
learns to read a pointer (`location.txt` at the program's per-user folder) that names the
folder the data is kept in, and the marker in that folder that says which copy of which data
set it holds. `inspect()` decides from those two text files and the folder's access list
whether the program may open the data: the chosen copy (`ok`), a folder that is not there or
holds no marker (`missing`), an older copy (`stale`), another data set or a copy being deleted
(`other`), a folder other accounts can change (`unsafe`), a pointer that cannot be read
(`broken`) or a move under way (`pending_move`).

Only a process that calls `enable_pointer()` reads the pointer, and it reads it once. Nothing
calls it yet, so no path changes; the start gate that will is a later change. The access rule
(`access_problem`, `adoption_problems`, `make_private`) uses the Windows security calls through
ctypes; two tests exercise them on Windows only.
