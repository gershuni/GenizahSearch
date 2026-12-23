## P3 desktop: A first index install stopped between its two steps loses its browse map
Where: `shared/index_swap.py::recover_index_dirs`, `shared/index_swap.py::swap_in_staged_index`
Opened: 2026-12-23

Installing a downloaded (or beside-built) index renames `tantivy_db.new` to `tantivy_db`, then
replaces the browse map with `browse_map.pkl.new`. On a computer with no index before, there is no
`tantivy_db.old`; if the program stops between those two steps, `recover_index_dirs` at the next
start applies the staged browse map only when `tantivy_db.old` exists, so here it deletes it
(`discarded-staged-browse-map`). The index opens without a browse map, and manuscripts show no
pages until the index is installed again. Found by reading the code (an external review,
2026-12-23), not reproduced; on `master-main` before the build marker as well, and the window is
one rename. Fix sketch: in `recover_index_dirs`, apply the staged map whenever `tantivy_db`
exists and `tantivy_db.new` does not, with or without `tantivy_db.old`.
