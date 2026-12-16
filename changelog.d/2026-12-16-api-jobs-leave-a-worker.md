## [Unreleased] -- The public API no longer makes website visitors wait for a search worker (web, branch `web/api-jobs-leave-a-worker`)

- **A visitor's search goes first.** The website's text and Parallels searches and the public
  API's share one queue of search workers (`web/research_jobs.py`, `GENIZAH_RESEARCH_WORKERS`).
  The queue served them first come first served, and the API's own limits (two heavy and two
  ordinary requests, up to four passage requests, and background and MCP jobs beside them) could
  fill every worker. On 2026-12-15 an AI agent's API searches did, for two hours, and Exact
  searches on the website took a median of about 20 s instead of 1 s. Now a free worker takes the
  oldest visitor's search first, and API jobs run on at most one worker fewer than there are (one
  of two in production). With a single worker the API still uses it, after any waiting visitor.
- **A place to wait is kept too.** API jobs may fill all but one of the queue's waiting places
  (`GENIZAH_RESEARCH_QUEUE_SIZE`), so the API alone can never get a visitor's search refused
  with "The search queue is full".
- **All of the API is covered.** Every API route builds its engine through
  `web/research_jobs.py::api_engine`, which now marks its jobs as API jobs: synchronous search,
  Parallels and passage requests, `/api/search/jobs` background jobs and the MCP server's jobs.
  The API's own limits in `web/search_api.py` are unchanged.
- **One log line a job.** Each job leaves `Research job: origin=... method=... outcome=...
  waited=...s ran=...s warm=...` in the server log (never its query), so the time spent waiting
  for a worker can be told from the time spent searching.
- **Cost.** In a flood the API gets one worker instead of two, so API callers see more 503 and
  504 answers; website visitors are no longer slowed by it.
