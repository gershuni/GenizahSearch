## P3 community: List sync scenario seed 17173 loses a removal: the entry stays in the cloud list after a settle
Where: `shared/lists_sync.py`; `tests/list_sync_scenarios.py` (invariant 11, removal-lost)
Opened: 2026-12-10

`python tests/list_sync_scenarios.py --seeds 17173-17173 --steps 200` fails invariant 11:
"settle: B removed 990002::fl::FLa from list_954c8612 at step 169, but row 121 is still in cloud
list 103". Desktop B removes an entry; after the settle the cloud row is still there. It failed
the same way in two separate runs (2026-12-10, with `tantivy`, `rapidfuzz` and `regex`
installed: without them downloads error out and the harness reports false invariant-3 failures).
Controls the same day: seeds 0-49 x 60 steps pass, and seed 11362 still fails as GS-28 says. The
seed is outside the suite's gate (500 seeds x 60 steps) and outside the documented 200-step sweep
(seeds 0-1999). A 2026-09-27 sweep of seeds 10000-19999 x 200 steps reported only invariant-5
seeds, so this may be newer than that sweep, or a scenario the harness's later growth made
reachable. Next: replay it with the harness's trace output, find whether the removal was never
queued, queued and dropped, or undone by a later download, then add the seed to the replay list.
