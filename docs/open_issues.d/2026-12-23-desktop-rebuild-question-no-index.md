## P3 desktop: The rebuild question says searching keeps working when no index is open
Where: `genizah_app.py::GenizahGUI._index_build_question`, `shared/index_swap.py::plan_build`
Opened: 2026-12-23

`plan_build` counts any non-empty `tantivy_db` folder as a live index, and with room on the disk
the question then says the new index is built beside the current one "so searching keeps working
meanwhile". After a build that did not finish (its marker left, `shared/tantivy_commit.py::start_build`)
or with a folder that has no `meta.json`, the program has no index open, so nothing keeps working.
The build itself runs right: beside, then swapped in. Found by an external review (2026-12-23),
not reproduced in the running program. Fix sketch: keep the build's place as `plan_build` decides
it, and choose the text by whether an index is open (`shared/tantivy_commit.py::index_ready`, or
the engine's own state); counting such a folder as no live index in `plan_build` instead turns a
linked folder's beside build into an in-place build that refuses the link.
