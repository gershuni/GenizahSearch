# Tests

Standard invocation:

```bash
python scripts/run_local_tests.py
```

## Why not `pytest tests/`

Measured 2026-09-09: the full non-GUI selection as ONE pytest process was
killed after **2h35m without finishing**, its memory far past the machine's RAM
and its time spent paging. It was not computing.

The same selection in chunks of <=30 files, each chunk its own process,
finished in 90.9 minutes with no chunk over 5.6 GB. Process LIFETIME is the
variable: this suite retains roughly 18 MB per module and never gives it back,
so 500 modules in one process crosses the machine's memory and throughput
collapses non-linearly. `scripts/run_local_tests.py` does that split, balances
the chunks by measured duration (`tests/lane_durations.json`), and runs four
lanes with a private `--basetemp` each.

## The release's local lane: `--local-data`

The public CI runs the full suite on every published commit, so a release does
not run it again locally. What CI cannot run carries the `needs_local_data`
marker: tests that skip there for want of a sidecar, the Tantivy index or the
private repository, and the files `conftest.py` does not collect on CI. The
list is `tests/needs_local_data.py`; `conftest.py` applies the marker.
`python scripts/run_local_tests.py --local-data` runs only those, in the main
checkout (a worktree has no data), and fails when any of them skips: a test
that skips there and on CI ran nowhere. Each public CI shard uploads its skips
and timings; `python scripts/fold_lane_timings.py --run <id>` folds the
timings into `tests/lane_durations.json` and `--skips` lists what skipped on
CI unmarked.

A test that needs the real Tantivy index takes the `real_web_state` fixture
(`tests/real_index.py`): it looks for the index where the apps do
(`Config.INDEX_DIR`), loads the catalogue and the search engine into
`web.state` for the module, and skips where there is no index.

xdist is installed but is not the answer here: its workers collect the whole
selection and persist across many files, and `--dist loadfile` keeps a file's
tests together without recycling the worker -- the shape that failed.

## Can the runner report success without running the tests?

No, and that is enforced rather than intended. Every path to a green run goes
through one pure function, `_verdict`, so the question is answerable by reading
about sixty lines; `tests/test_run_local_tests_gate.py` drives that function
directly and asserts each red path, and the three fixes below were each proven
to redden it before being trusted.

A run fails on: a non-zero chunk exit, a chunk with no parseable summary (an
OS-killed chunk, a crashed interpreter, a usage error), a chunk that recorded
no result at all, a chunk reporting failures while exiting 0, and zero tests
passed overall.

pytest exit 5 (`NO_TESTS_COLLECTED`) is the subtle one and is split by what the
chunk accounted for. `43 deselected` or `3 skipped` means the tests were found
and deliberately not run -- legitimate, and printed rather than hidden.
`no tests ran` accounts for nothing, which is what a renamed module or a
mistyped path looks like, and fails. Codex found this on PR #337: exempting
every exit 5 let one passing test in any other chunk print "All chunks passed."
over a chunk that ran nothing.

Two related traps, same review. A directory may only be excluded from the plan
if the marker expression already deselects its tests -- otherwise the exclusion
silently removes tests the equivalent CI command runs, which is what had
happened to `tests/e2e/` (no e2e job exists in `ci.yml`; the main `tests` job
runs it). And the summary parser now searches each category independently,
because pytest does not emit them in a fixed order: it puts `errors` last, and
`failed` before `passed`, so the previous ordered pattern read a real line of
this suite's own output as `426 passed / 200 errors` while losing its 2 skipped
and 53 deselected entirely.

### `-m` is honoured, not overridden

The same exclusion rule has to answer to the *active* expression, not the
default one. `-m "not gui"` selects 632 tests under `tests/render_smoke/` and
`tests/atlas_bake/`, and those directories were being dropped unconditionally
-- 632 selected tests silently omitted, under a header claiming they were
deselected, exiting green. So the decision is now asked of pytest
(`--collect-only`) rather than parsed out of the expression text:

| the expression | what happens to the directory |
|---|---|
| deselects every test in it | skipped, and reported, since skipping changes nothing |
| selects any test in it | **planned in chunks of its own**, so it runs without sharing a process |
| cannot be answered (e.g. a malformed `-m`) | the run **aborts** -- "I could not tell" must never mean "safe to omit" |

The routine run pays nothing for this: under the default expression the answer
is a constant, and `test_a_directory_is_only_skipped_when_the_markers_really_deselect_it`
is what verifies that constant against the collector once per suite run.
Collecting `tests/render_smoke/` costs 34 seconds, so probing it on every run
would be 10% of the wall clock spent re-learning a known fact.

## The one check that is not in any routine run

The offset verifier's tests (`test_verify_v3_review_offsets.py`), which prove
the verifier can FAIL, are kept in the private repository. They used to do that
against the real `discovery-v5-REVIEW.db` (3.45 GB, 519,382 rows), copying it
once per mutation: **3,396 seconds for six tests, 66.5% of the entire suite's
module time** -- and paid only here, because the file is `skipif(DB is None)`
and CI has no review DB.

The mutation matrix now runs against a small fixture
(`review_offsets_fixture.py`, kept in the private repository too), in about a
second. The full-artifact check is there as well, it did not vanish: it fails
on missing data instead of skipping, takes an `--expect-rows` count before
promoting a rebuild, and is registered to run nightly.

A green routine suite is NOT evidence that the artifact verified. On a routine
run that check does not execute at all.

## Slow tests

Some tests are decorated with `@pytest.mark.slow` because they perform sustained
HTTP-burst soaks or other long-running validations. Examples:

- `tests/test_search_api_soak.py` (Phase 78 rate-limit soak — D-22 form 1)
- `tests/e2e/test_performance.py` (existing performance suite)

Phase 78 (Concern #7 from 78-REVIEWS.md) **deliberately does NOT** add a
repo-wide `addopts = -m "not slow"` default-exclude to `pyproject.toml`. That
would silently exclude slow tests for every developer + CI invocation,
changing behavior for tests unrelated to Phase 78.

CI organisation: `.github/workflows/ci.yml` has eight jobs, six of which run
tests (job names as in the workflow file; `tests-all` only reports the shards):

- `lint-and-docs` -- `ruff check .` and `python scripts/check_docs.py`; no pytest.
- `tests` -- `python scripts/run_local_tests.py -m "not gui and not render_smoke
  and not atlas_bake" --shard K/3 -j 2`: the runner's own chunks, split into
  three shards per OS, one job each (since 2026-10-19; as one process the
  Windows lane took 41-52 min). Slow tests are NOT excluded here -- Concern #7
  preservation. Each shard uploads `lane-timings-<OS>-shard-<K>` (each file's
  seconds and the skipped tests; `--timings-out`), kept 30 days.
- `tests-all` (shown as `tests`) -- one pass/fail for all the shards.
- `render-smoke-tests` -- `pytest tests/render_smoke -m render_smoke`, the NiceGUI lane. The development
  repository runs it only through `.github/workflows/dev-render-smoke.yml`: on Linux, once, when a
  PR is given the label `render-smoke` (check `render-smoke (labelled, ubuntu-latest)`). Run it
  locally on a release PR, or a PR that changes what a web page shows (the Help text too).
- `gui-tests` -- `python scripts/run_gui_tests.py`, the Qt lane, headless (`offscreen`) on both
  systems, in three shares each (`--shard K/3`); without `--shard` the script runs every file, the
  same way locally unless `QT_QPA_PLATFORM` is set. The
  development repository runs it only through `.github/workflows/dev-gui-tests.yml`: on Linux,
  once, when a PR is given the label `gui-tests` (check `gui-tests (labelled, ubuntu-latest)`).
  Run it locally on a release PR, or a PR that changes desktop code.
  **Both labelled lanes start only for the label, never for a push** (since 2026-12-16: rerun on
  every push, the two had used 1,344 of the free plan's 2,000 monthly Actions minutes by
  mid-December). The label is for the Linux result before publishing: put it on after the PR's
  last push, both labels in one step if the PR wants both (adding one label runs the other
  labelled lane again). A push leaves the new commit with no check under the lane's name; to
  test it, take the label off and put it back.
  `tests/test_ci_workflows.py` keeps both copies' steps equal to the jobs they copy.
- `slow-tests` (Phase 78, R2-#5) -- `pytest -m slow tests/`, the dedicated gate
  for the soak suite.
- `atlas-bake-tests` -- `pytest tests/atlas_bake -m atlas_bake`.
- `web-requirements` -- installs `requirements-web.txt` alone (no desktop stack), checks that
  `web.main` imports, and runs `tests/test_web_requirements_complete.py` and
  `tests/test_health_endpoint.py`.

### Running slow tests explicitly

```bash
# ONLY the slow lane, through the bounded runner:
python scripts/run_local_tests.py -m slow

# Only Phase 78's rate-limit soak (one named file is fine directly):
pytest tests/test_search_api_soak.py -m slow

# Everything but slow. The runner's -m REPLACES its default expression, so
# the lanes it normally excludes must be repeated:
python scripts/run_local_tests.py -m "not slow and not gui and not render_smoke and not atlas_bake"
```

A path-less `pytest -m slow` collects from the rootdir and is the shape the
section above forbids; do not write it.

The `slow` marker is registered in `pyproject.toml` so `--strict-markers`
workflows accept `@pytest.mark.slow` without UnknownMark warnings.
