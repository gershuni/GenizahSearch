## P3 desktop: Turning the page or the volume in Browse fetches none of the new page's corrections or versions
Where: `genizah_app.py::GenizahGUI._browse_refresh_pgp_for_page`, `genizah_app.py::GenizahGUI._check_document_community_status`
Opened: 2026-12-22

The "Version" chooser's corrections and community versions are fetched for one page, by
`_check_document_community_status` (`get_page_versions(doc_id, page_num)`, then the corrections
filtered to `page_number == page_num`). It runs when Browse opens a manuscript, when the Reading
Desk is left and after a correction is saved, but not when the reader turns to another page of the
same manuscript (next / previous, the page list, a folio of a Part) or switches volume
(`_on_browse_volume_changed`): those paths only fetch the page's editions and translations again
(`_browse_refresh_pgp_for_page`). The new page's own corrections appear only after leaving the
manuscript and coming back (a page whose corrections were fetched shows them again when the reader
returns to it, `desktop/edit_mode.py::page_drawn`). The Manuscript Viewer fetches them on every page
(`_rd_load_versions`).

Fix sketch: on a page turn, fetch the page's versions and corrections off the GUI thread (a worker
like `PGPSourceWorker`, keyed by manuscript and page, its stale answers dropped) and add them after
the editions when it answers. Calling `_check_document_community_status` on each page turn would do
it, but it makes the requests on the GUI thread behind a forced server check (500 ms when the server
does not answer), on every page turn.
