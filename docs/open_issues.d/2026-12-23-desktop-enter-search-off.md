## P3 desktop: Enter in the search box starts a search while Search is off
Where: `genizah_app.py::GenizahGUI.toggle_search`, `desktop/index_download.py::mark_no_index`
Opened: 2026-12-23

With no search index (the start found none, or the one there is from a build that did not finish,
which is no longer opened), `index_download.mark_no_index` turns the Search buttons off and says
why. Enter in the search box still starts a search: `toggle_search` asks only whether there is a
searcher, not whether Search is on, so the search runs against no index and says "No results
found" having searched nothing. Reproduced on `master-main` (2026-12-23) with the search-bar
fixture of `tests/test_desktop_search_bar_keys.py`: after `mark_no_index`, Return and Enter in
the query field each started the search, in English and in Hebrew. The same holds while a Re-index
in place runs (`_set_search_available(False)`). Fix sketch: `toggle_search` returns unless a
search is running or `btn_search` is enabled, as the button itself does; a test like the one
above.
