## P3 desktop: A seam build tried again after a refused commit keeps the bar at 95 % and its time estimate grows
Where: `shared/index_build_progress.py::BuildClock`, `desktop/index_rebuild_bar.py::progress_line`, `shared/indexer.py::Indexer._build_seams_retried`
Opened: 2026-12-22

When Windows refuses the seam index's commit ("Access is denied"), `Indexer._build_seams_retried`
removes the attempt's folder and builds the seams again from the start (up to three attempts). The
refusal comes at the commit, after the last chain: the bar already shows 95 % (`PHASE_WEIGHTS`:
pages, aggregates, commit and seams add up to 0.95). The new attempt reports `seams` from 0 again,
which is less than the bar holds, so `BuildClock.update` keeps the bar still (it never goes back)
until the attempt passes 95 % at its own end. Meanwhile `remaining_seconds` divides the time
elapsed by the held fraction: at a held 95 % it reads elapsed x 0.05 / 0.95, so the estimate
grows while the build works, about one minute left at 1,100 s and two at 1,200 s. Nothing on the
bar says the step is being done again; the retry is only in the log. Found by a review of the
commit retry (`shared/tantivy_commit.py`), whose design kept the bar monotonic on purpose. It needs
the refusal at the seam commit itself (how often that happens was not measured on its own); not
reproduced on the bar. Fix sketch: report the retry as a phase tick of its
own (`phase_callback('seams_retry', attempt, attempts)`); `BuildClock` notes it, keeps the
percentage still and answers `minutes_left` None until a tick passes the held fraction again; and
`progress_line` says "writing the seams again" for that stretch, as it says "writing it to disk"
for the commit.
