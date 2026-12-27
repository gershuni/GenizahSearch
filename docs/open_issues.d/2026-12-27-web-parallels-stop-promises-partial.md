## P2 web: Stop in Parallels Search promises partial results and leaves none
Where: `web/pages/parallels.py` (the label under Stop, `run_search`), `web/research_jobs.py::IsolatedEngine._wait_for`
Opened: 2026-12-27

Under the button stands "and show partial results". The search runs in a worker process, and a cancel ends
that worker and raises `InterruptedError`, which `run_search` turns into None: the page then says "No
results", as if the text had no parallels. Read in the code. Fix: have the worker hand over what each chunk
found, as the text search hands over its early rows; or take the promise off the page and say that the
search was stopped.
