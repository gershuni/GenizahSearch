## [Unreleased] -- Search recall harness: decided on unrounded figures, secondary claims computed, run only on the exact frozen code (ci, branch `claude/recall-holdout-exact-freeze`)

Tooling only; nothing changes what the website, the desktop, the API or MCP offer.

- **Unrounded figures decide.** `scripts/decide_search_recall.py` compares each rule's unrounded
  bound or ratio with its threshold; figures are still printed and written to 4 places, and
  `decision.json` also has `value_unrounded`. Before, a bound of -0.01004 rounded to -0.0100 and
  met `>= -0.01`. `summary.json` is unchanged.
- **Secondary claims.** A registration may give `secondary`: paired rules written as cells are,
  checked as cells are before any holdout slice is used. The decision step computes them with the
  registration's seed and resamples, prints them in their own block ("secondary, not decisive")
  and writes them under `secondary` in `decision.json`. They never change PASS or NOT PASSED.
- **Only the exact frozen code.** A holdout run, its decision, and the review's `sheet` and
  `score` are refused unless HEAD is exactly `freeze.dev_commit` (a short id resolved) and no
  tracked file has changes; the refusal names the commit or the files. This replaces the check
  that `freeze.dev_commit` is HEAD or an ancestor of it. Trial runs and trial sheets are not
  checked.
- **Errors left out, said.** Each paired rule's line says how many queries an error left out
  (restricted) or counted as a miss (unrestricted); `decision.json` has `left_out_for_errors` and
  `errors_counted_as_misses`.
- Docs: `docs/guides/SEARCH_RECALL_HARNESS.md` ("The development sample and the holdout",
  "Deciding a holdout question", "The blind review").
- Tests: `tests/test_search_recall.py` (a paired and a time rule at their threshold +-0.00004;
  secondary claims read, refused and never deciding; the errors left out; the exact-code check
  in a temporary repository and in each step).
