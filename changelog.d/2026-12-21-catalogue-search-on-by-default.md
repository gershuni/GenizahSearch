## [Unreleased] -- Catalogue search on by default on the website (web, branch `claude/catalogue-search-on-by-default`)

### Changed

- **The catalogue text search is on unless it is turned off on purpose**, on the website as on the
  desktop. `CATALOG_TEXT_SEARCH_ENABLED` unset, empty or not understood now leaves it on; only `0`,
  `false`, `no` or `off` turn it off (`shared/catalog_text_service.py::catalog_text_enabled`). It was
  off on the website unless set. Nothing changes where the flag is already set to on.
- Still fail-closed (decision 0004): without `catalog_data/catalog_text.db`, opened and checked, the
  website offers no Catalog mode and the API refuses `search_mode='catalog'`, so the code can still
  go up before the file. Where the file is present, the website now opens it at startup unless the
  flag is turned off.
- Docs: CLAUDE.md's switch table, `docs/guides/ENV_VARS.md`, `docs/guides/DEVELOPER_GUIDE.md`,
  `docs/architecture/DATA_LIFECYCLE.md`, `docs/SEARCH_API.md`.
- Tests: `tests/test_catalog_text_service.py` (unset, empty and mistyped values leave it on; the off
  values turn it off; no file, nothing served), `tests/test_desktop_catalog_search.py` (both apps'
  default is on).
