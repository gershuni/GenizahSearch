## P3 desktop: A Re-index in place that is cancelled or fails turns Search back on with no index open
Where: `genizah_app.py::GenizahGUI.on_index_cancelled`, `genizah_app.py::GenizahGUI.on_index_error`, `genizah_app.py::GenizahGUI._end_index_build`
Opened: 2026-12-23

A Re-index in place (no room to build beside the current index) closes the open index and
empties its folder before it writes the new one. When it is cancelled or fails,
`_end_index_build` turns the Search buttons back on (`_set_search_available(True)`) and nothing
reopens an index or marks that there is none, so a search runs against no index and finds
nothing. After Cancel the status line also says "Index rebuild cancelled. The index you had is
unchanged.", which holds only for a build beside the current index. Since the build marker
(`shared/tantivy_commit.py::start_build`) the folder left is no index, so the next start offers
the download or a build; until then the window says otherwise. Found by reading the code, not
reproduced in the running program. Fix sketch: for an in-place build, after Cancel or an error,
call `self.searcher.reload_index()` and, when it opens nothing, `index_download.mark_no_index`;
say on Cancel that the earlier index was removed for the rebuild, and how to get one back.
