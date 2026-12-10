## [Unreleased] -- Search for parallels from a long page no longer fails with "414 Request-URI Too Large" (web, branch `claude/lucid-maxwell-57r3tt`)

- Browse's "search for parallels" and Quick View's Find Parallels put the page's text in the address
  (`/parallels?text=`). They cut it to 2,000 characters, but a Hebrew letter is six characters
  encoded, so a long page (Ms. FR 9-002.1, page 16) made an address of about 12 KB. nginx refuses a
  request line over 8 KB, and the reader got its error page instead of Parallels Search.
- The text is now kept in the browser's user storage (`web/parallels_handoff.py`), and the page goes
  to `/parallels?handoff=<id>`. The whole page arrives. So does a whole manuscript ("all pages"), up
  to 200,000 characters; past that, the page says it was cut. A reload finds the same text: the last
  three texts are kept for a day. An id the browser does not hold, such as an address shared with
  someone else, opens Parallels Search with no text, and the page says so. The empty search's
  "Search as a passage in Parallels Search" hands its query over the same way when clicked.
- Where the storage refuses, the link carries the text as before. `shared/edition_target.py::parallels_url`
  now cuts by encoded size (6,000 characters, about 1,000 Hebrew letters), so that address always fits.
  The same goes for the empty-search link's address, used when it is opened in a new tab. Old
  `?text=` links open as before.
- Tests: `tests/test_parallels_handoff.py` covers the handoff and the fallback link. It also fails a
  sender that builds a `text=` link again. `tests/render_smoke/test_parallels_handoff_render_smoke.py`
  drives the page.
