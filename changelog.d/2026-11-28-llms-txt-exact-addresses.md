## [Unreleased] -- /llms.txt and the AI tools page give the exact addresses that read a manuscript (web, branch `claude/clever-villani-2ad3cf`)

`/llms.txt` and the /ai page now list, with their method and parameters, the addresses an AI
agent or a script can use to read one manuscript (new `web/agent_addresses.py`, one list for
both):

- **Plain pages:** `/manuscript/<sys_id>` and `/manuscript?shelfmark=<shelfmark>` (a loosely
  written shelfmark is resolved), `/manuscript/<sys_id>/page/<uid>`, and
  `/browse?sys_id=<sys_id>&page=<n>` for a person in a browser.
- **JSON:** `GET /api/browse`, `GET /api/chatgpt/manuscript-details` with its sections, and
  `POST /api/search` with the body that looks a shelfmark up (a GET is refused).
- **MCP:** the server's address and the tool that looks a shelfmark up, only while
  `MCP_ENABLED` is on, as on the record page.

On /ai the list is a section of its own, "Addresses for AI agents and scripts", with each
address as code and its words in the page's language, and a link to `/llms.txt`. The old
advice in `/llms.txt` to wait for Browse's scripts before reading the page is gone: it now
points a fetcher that runs no scripts to the record page, and states what robots.txt allows.
Tests take every address from the served file and request it: the routes alone
(`tests/test_llms_txt.py`) and the real application, Browse included
(`tests/render_smoke/test_ai_addresses_render_smoke.py`).
