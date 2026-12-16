## [Unreleased] -- The labelled test lanes run when the label is added, not on every push (ci, branch `claude/busy-turing-ix75bd`)

- **Only the label starts them.** The development repository's two labelled lanes
  (`.github/workflows/dev-gui-tests.yml`, `dev-render-smoke.yml`) ran again on every push to a
  labelled PR. By mid-December 2026 they had used 1,344 of the free plan's 2,000 monthly Actions
  minutes (gui-tests 731 in 85 runs, render-smoke 613 in 79; `lint-and-docs` 538; 176 went to
  runs a newer push cancelled), and the account's Actions stop at the allowance. Each lane now runs
  once, when its label is put on: label after the PR's last push, and take the label off and put
  it back to test a newer commit. A push leaves the new commit with no check under the lane's
  name, never a skipped one.
- **Run the lanes locally first**: `python scripts/run_gui_tests.py` and
  `pytest tests/render_smoke -m render_smoke` (`tests/README.md`).
- The workflows' comments no longer say most of the minutes go to `lint-and-docs`.
- Tests: `tests/test_ci_workflows.py` (`test_only_a_label_starts_the_lane`).
