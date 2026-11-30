## [Unreleased] -- Agent searches no longer refused while the server is idle (web, branch `claude/research-queue-room-d3a817`)

### Fixed
- **About one agent search in seven was refused as busy (`research_queue_full`), with no search
  running.** Both background-job stores (`web/chatgpt_jobs.py`, used by the MCP server and the GPT,
  and `web/research_api.py`, behind `POST /api/search/jobs`) counted finished jobs, kept ten
  minutes for their results, against the 32-job limit. So the whole server could start only 32
  searches every ten minutes, however idle it was. One long Claude-connector session on
  2026-11-29/30 had 372 of its 2,003 searches refused. Almost every one of its searches finished in
  under half a second, and 353 of the 374 refusals came when 31 to 33 searches had started in the
  ten minutes before. The limit now counts only searches still running. Finished results are bounded
  on their own (512 jobs, plus the existing storage limit), and the oldest are released early when
  room is needed. The protections stay in place: two running jobs per address, 32 running jobs, one
  chunk search at a time, the per-minute and daily limits, and the storage bound.
- **A busy refusal now says when to try again.** `research_queue_full`, `research_jobs_busy` and the
  storage refusal carry `Retry-After`. The MCP search tools send a refused search again after it,
  within 15 seconds in all, because a refused search started nothing. The search tool's description,
  the MCP server instructions and the research skill tell agents to wait `retry_after_seconds` and
  send the same search again.
