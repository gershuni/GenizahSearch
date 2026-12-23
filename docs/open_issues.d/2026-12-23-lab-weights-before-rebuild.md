## P3 desktop: The Lab's letter weights are saved before its rebuild starts, so an interrupted rebuild leaves them out of step with the Lab index
Where: `shared/lab_engine.py::LabEngine.rebuild_lab_index`, `genizah_core.py::calculate_smart_weights`
Opened: 2026-12-23

`rebuild_lab_index` first calls `calculate_smart_weights`, which writes the new letter weights to
`Config.LAB_WEIGHTS_FILE`; only then does it close the Lab index, wait half a second and start
the build (`start_build`). A rebuild stopped in that half second (the program closed, the machine
switched off) leaves the earlier Lab index with the new weights, and `LabEngine.__init__` loads
both at the next start: with dynamic weighting on, a query's fingerprint and the indexed ones are
made with different weights and real matches can be missed. Once `start_build` has run, the
build marker keeps the Lab index shut until a rebuild finishes, so the window is that half second.
The opposite case is open too: `calculate_smart_weights` logs and ignores a failure to write the
file, so after a rebuild that finished the next start loads the earlier weights with the new
index. Found by reading the code (an external review, 2026-12-23), not reproduced; on
`master-main` before the marker as well. Fix sketch: write the weights into the Lab index's
folder after `start_build` and before `finish_build` (or start the build first), and fail the
rebuild when they cannot be written.
