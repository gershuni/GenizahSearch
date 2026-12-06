## P3 data: The alias index's built-in collision safety net is empty
Where: `shared/shelfmark_bridge.py::_BUILTIN_COLLISION_KEYS`, `load_collision_keys`

`load_collision_keys` reads `reports/leading_zero_collisions.csv` and, when the file is absent, logs
at INFO and relies on `_BUILTIN_COLLISION_KEYS`, which its comment calls a safety net that "applies
even when reports/leading_zero_collisions.csv is absent". The set is empty (`set()`, "initially
empty; populate via audit findings"), so a deploy or checkout without the CSV indexes every
leading-zero collision key and resolves those CUDL aliases to one of the colliding records, with
nothing above INFO in the log. Found while moving the other reports out of `reports/` (the gate file
stays tracked for this reason). Fix sketch: seed the set from the current CSV's `normalized_key`
column, or log a WARNING (or fail the alias-index build) when the gate file is missing.
