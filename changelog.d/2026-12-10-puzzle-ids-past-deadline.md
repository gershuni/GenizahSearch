## [Unreleased] -- Saved puzzles: a lookup of NLI's new image ids that ran out of time asks nothing later (web + desktop, branch `fix/puzzle-ids-past-deadline`)

Opening a saved puzzle looks up NLI's current image ids within a time budget, a few lists at once.
A lookup that got a request slot only after the budget ran out still asked NLI, after the puzzle had
already opened with the old ids: a thread that started late, or a wait for a slot that ran a little
past the budget. Now the finder tells its lookups when it stops waiting, and a lookup that gets a slot
after the deadline or after that signal gives the slot back without asking
(`shared/puzzle_image_ids.py`, `ImageIdFinder.canvases_now` and `_prefetch`).
