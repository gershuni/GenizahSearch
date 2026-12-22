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
manuscript and coming back, and the last page's stay in the chooser under the new page (see the
next issue). The Manuscript Viewer fetches them on every page (`_rd_load_versions`).

Fix sketch: on a page turn, fetch the page's versions and corrections off the GUI thread (a worker
like `PGPSourceWorker`, keyed by manuscript and page, its stale answers dropped) and add them after
the editions when it answers. Calling `_check_document_community_status` on each page turn would do
it, but it makes the requests on the GUI thread behind a forced server check (500 ms when the server
does not answer), on every page turn.

## P3 desktop: The "Version" chooser can keep the previous page's versions after a page change offline, or when the new page has no editions
Where: `desktop/result_dialog.py::ResultDialog._rd_load_versions`, `desktop/result_dialog.py::ResultDialog._on_rd_pgp_loaded`, `genizah_app.py::GenizahGUI._on_browse_pgp_loaded`
Opened: 2026-12-22

Choosing one of those items draws the previous page's edition or correction under the new page.
In the Manuscript Viewer `_rd_load_versions` returns before it rebuilds the chooser when the
corrections server does not answer, and `_on_rd_pgp_loaded` returns before it rebuilds it when the
page has no sources, so the chooser keeps the last page's items (and the one selected). In Browse a
page turn rebuilds the chooser only when the new page has sources (`_on_browse_pgp_loaded`), and the
rebuild puts the previous page's corrections back after the editions. Find Parallels and Cite read
the chooser, so they can name the previous page's version too. Found in review of the toggles and
Exit Edit change, from the code.

Fix sketch: empty the chooser to V0.8 when a page is shown (`load_page`, `load_local_page`,
`browse_render_page`), before the asynchronous fills, and fill it only with what was fetched for
that page.
