## [Unreleased] -- The web process no longer logs a line per outgoing request (web, branch `web-about-image-log-volume`)

### Fixed
- **The web process logged 883K lines (55 MB) in 4.6 hours** on the live server on 2026-12-13,
  formatted by a rich console handler on the event loop's thread (a py-spy sample showed
  `rich/text.py::highlight_regex` there). The handler and the root logger's INFO level come from the
  MCP SDK: `MCPServer()` calls `logging.basicConfig` when the public MCP server is on. The two
  largest sources are gone:
  - httpx's `HTTP Request:` INFO line for every request (86K lines): httpx and httpcore now log at
    WARNING (`web/log_levels.py::quiet_request_loggers`, called by `web/main.py` at import), so their
    warnings and errors are still written.
  - `[get_user_client] No auth_session tokens` (62K lines), written for every signed-out visitor's
    community read, is now DEBUG (`web/supabase_client.py::get_user_client`).
  `tests/test_web_log_levels.py` reproduces the live configuration (root at INFO with a handler)
  and checks both, and that `web/main.py` makes the call at module level.
