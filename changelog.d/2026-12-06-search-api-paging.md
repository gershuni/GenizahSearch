## [Unreleased] -- The Search API reads past its first page, keeps recent results, and says what `score` is (web, branch `claude/search-api-paging`)

- **Paging.** `POST /api/search` answers with `next_cursor`; the same request with `cursor` set to
  it returns the next results, to `SEARCH_API_MAX_DEPTH` (default 1,000, never below a mode's own
  largest `limit`). A cursor is signed and bound to its request and to the index generation (the
  index, editions and sidecar files, and the process: a restart expires every cursor). Pages are
  slices of one list: no result twice, none skipped. `request.offset` gives a page's position.
  New error codes `invalid_cursor`, `cursor_mismatch` (400), `cursor_expired` (409) and
  `paging_interrupted` (503), new warning `paging_depth_reached`, new capabilities
  `limits.search_max_depth` and `limits.search_cache_ttl_seconds` (`web/search_paging.py`).
- **Result cache.** The web process keeps complete search results for `SEARCH_API_CACHE_TTL`
  (300 s), bounded to 64 MB and 512 searches (`web/search_result_cache.py`), so a repeated request
  or the next page runs no search. Only a result in a complete, stable order is kept or paged:
  never an error, a search cut off by time, a partial crossing result or one whose editions leg
  failed; a search that reached its candidate limit is kept with its warning. A cached answer
  still counts against the per-minute limit and the daily budget. The usage event says
  `cache_hit`.
- **MCP and the facade.** `search_manuscripts` takes `cursor`; the facade passes it through, and
  every saved page of a job carries the search's `next_cursor`. The research skill's `search.py`
  and `stage.py` take `--cursor`.
- **Documentation fixed.** `docs/SEARCH_API.md` said `score` was the order of the results. It is
  not with the scholarly editions (reciprocal rank fusion of two indexes, each result keeping its
  own index's score), for matches read across a page break, for all-star Responsa queries, or for
  the unscored title, shelfmark and catalog modes. The ranking is unchanged.
- Deploy: code only.
