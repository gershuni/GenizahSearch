## [Unreleased] -- More of the addresses agents guess are answered (web, branch `claude/agent-guessed-paths-4f4f60`)

The server logs show agents asking for addresses the site does not have. Each of these now
redirects (307, `Cache-Control: no-store`) to the address it was looking for, or says what to
send:

- The documentation: `/redoc` to `/api/redoc`; `/swagger` and `/api-docs` to `/api/docs`;
  `/swagger.json`, `/api/swagger.json` and `/api/v1/openapi.json` to `/api/openapi.json`;
  `/SEARCH_API.md`, `/api/SEARCH_API.md` and `/docs/SEARCH_API.md` to the API reference.
- A shelfmark in the record page's path: `/manuscript/ARAB-YEVR%20260` redirects to
  `/manuscript?shelfmark=ARAB-YEVR%20260`, which opens the record (it was 404 "No such
  manuscript"). A shelfmark with a slash in it is kept whole. Only the corpus's own form of a
  system number (`99...`) is read as one, so `/manuscript/3381/49` is the shelfmark `3381/49`.
  The page event's outcome is `shelfmark_in_path`.
- `/manuscripts`, `/manuscripts/<sys_id>` (with `/text` or `/page/<uid>`),
  `/manuscripts/<shelfmark>` and `/manuscripts?q=` redirect to the record page's own address.
  A system number followed by anything else is still 404.
- Under `/api`: `/api/manuscript/<sys_id>`, `/api/manuscripts/<sys_id>`,
  `/api/manuscripts?q=<sys_id>` and `/api/chatgpt/manuscript/<sys_id>` redirect to
  `/api/browse?sys_id=<sys_id>` (with `page` or `p_num` if given); with a shelfmark or nothing,
  they are 404 with a `detail` giving `/api/browse`, the record page and the shelfmark lookup.
  `/api/chatgpt/manuscript-details/<sys_id>?section=...` redirects to the query form; without a
  valid section it is 404 with the form and the sections.

Every target is an address `/llms.txt` and `/ai` list, or one the API serves. The texts are in
`web/api_near_misses.py`. Tests: `tests/test_api_near_misses.py` and `tests/test_record_page.py`;
each new case failed with the change taken out.
