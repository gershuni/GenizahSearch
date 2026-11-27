## [Unreleased] -- Requests an agent guessed now work, or say what to send (web, branch `claude/pr3d-route-fixes-feb89f`)

A server log showed one AI agent making about 3,000 requests to find one manuscript. Many
were near misses of addresses the site has. Now:

- `/browse` reads `q`, `query` and `search` as the shelfmark when the address has neither
  `sys_id` nor `shelfmark` (in that order: `sys_id`, `shelfmark`, `q`, `query`, `search`; a
  blank value counts as not given).
  `fl_id` still names the page. The page's head tags still go through `web/browse_head.py`.
- `/openapi.json`, `/docs` and `/api/` redirect (307) to `/api/openapi.json` and `/api/docs`.
- `GET /api/browse?sys_id=...` with nothing naming a page (no `uid`, `p_num`, `fl_id` or
  `version`) opens page 1; it was a 400. `page` is read as `p_num`; both given with different
  values is 400 `locator_conflict`. An empty `sys_id` is a 400; spaces around a system number
  are ignored.
- The refusals say what to send: `GET /api/search` and `GET /mcp` (still 405,
  `Allow: POST`) say to POST and where the documentation is; a shelfmark sent to
  `/api/browse`, as `shelfmark=` or as the `sys_id`, is 400 `invalid_request` with the address
  that looks it up (`/manuscript?shelfmark=...`) and the shelfmark search. One status changes:
  a `sys_id` that is not all digits together with a page locator used to be looked up as given
  (with `p_num`, 404) and is now this 400.

The texts are in the new `web/api_near_misses.py`. Tests: `tests/test_api_near_misses.py`
(the real application with its `/api` mount for the redirects) and
`tests/render_smoke/test_browse_query_aliases_render_smoke.py`; each part was removed in turn
and a test failed for it.
