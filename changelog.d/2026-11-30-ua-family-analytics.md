## [Unreleased] -- Usage events tell AI clients, scripts and the research skill apart (web, branch `claude/ua-family-analytics-ddd29e`)

- `search_api_request` and `mcp_tool_call` carry `ua_family`, a coarse class of the caller's
  User-Agent from a fixed set (`genizah-skill`, `claude-code`, `claude-user`, `openai-mcp`, `codex`,
  `chatgpt-user`, `google-agent`, `python-requests`, `curl`, `headless`, `browser`, `other`;
  `web/api_hardening.py::ua_family`). The User-Agent itself is never recorded. A call through the
  MCP server is classed by the MCP client's User-Agent, also in the events of the routes it reaches.
- `GET /api/chatgpt/manuscript-details` records `search_api_request` (endpoint
  `manuscript_details`) with its channel and status, the daily budget's 429 included. It recorded
  no event before.
- The research skill sends `genizah-research-skill/<version>` as its User-Agent on every request
  (`skills/cairo-genizah-research/scripts/_config.py`).
- Documented in `docs/SEARCH_API.md`, "Usage events". Tests: `tests/test_ua_family.py`,
  `tests/test_skill_user_agent.py`, `tests/test_mcp_server.py`.
