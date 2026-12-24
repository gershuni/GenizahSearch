## P3 web: Browse by Identification takes seconds of the server for each opening, and visitors queue
Where: `web/pages/catalog_browse.py::create_catalog_browse_page` (`refresh_results`, `_resolve_all`)
Opened: 2026-12-23

Measured 2026-12-23 on a local test server with one worker, the page opened with no filter: one visitor
sees the list after 4 to 6 s, three at once after 8 to 12 s. The catalogue file's own reads are not the cost
(the list, the library counts, the printed marks and the 50 rows' records took under 0.2 s together). Not
timed: the text preview of every row (`_resolve_all` reads one or two pages of the search index for each of
the 50 rows, though a preview shows only in a row the reader opens), the corpus-wide sets behind the PGP
and transcription filters, and the drawing of the table.

Since 2026-12-23 the page shows that it is loading until the list is drawn; the time itself is as before.

A fix to try first: read a row's text preview when the row is opened.
