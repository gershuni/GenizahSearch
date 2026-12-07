## [Unreleased] -- Search recall harness: a holdout registration can name a candidate, fixes the run's conditions, and is decided by the harness (ci, branch `claude/recall-holdout-candidate-decide`)

Tooling only; nothing changes what the website, the desktop, the API or MCP offer.

- **A candidate in a holdout registration.** `configs` may name `fuzzy-maxshort-v1` or
  `fuzzy-weighted-v1` while `GENIZAH_RECALL_HARNESS_CANDIDATES=1` is set; without the switch the
  run is refused and the message says how to set it. The registered order is the run's order.
- **The registration fixes the run.** A holdout run now needs `query_timeout_s`,
  `native_matching`, `training_overlap`, `resamples`, `index` (`meta_json_sha256`, `num_docs`,
  `format`) and `freeze` in the file, and refuses an argument or an index that differs. Left out,
  each argument is taken from the file.
- **The freeze.** A registration whose `freeze.dev_commit` or `freeze.private_commit` is empty is
  refused, and so is one whose `freeze.dev_commit` is not HEAD or an ancestor of it.
- **The decision.** `scripts/decide_search_recall.py` reads `cells`, `margin` and `guards`,
  recomputes each bound with the registered seed and resamples, and prints and writes PASS or
  NOT PASSED (`decision.json`) with every rule's figure. Three kinds of rule: a paired
  difference (`lb95_one_sided`, restricted or `user_recall@k`), a time ratio per kind of search
  (`mean_seconds_ratio`), and a scored review, whose file format is new
  (`search-recall-review/1`). A rule that cannot be computed fails. A registration whose rules
  the step could not compute is refused before the slice is consumed.
- **A search over the time limit is run again.** A search longer than the time limit and 5 s
  is not stored on its first overrun (`overruns.jsonl`); the next invocation runs it again, and a
  second overrun is stored, flagged `overrun`, and counted. `run.json`, `summary.json` and the
  decision give the counts `dropped_and_rerun` and `kept_after_second_overrun`. Every run does
  this.
- **A holdout run resumes only on the commit that started it.**
- **The blind review.** `scripts/search_recall_review.py sheet` builds the review guard's sheet
  from a run (pooled, shuffled with the guard's `sheet_seed`, which is now required, no
  configuration named) and its key; `score` joins the judged sheet with the key into the scored
  review. The unrestricted searches now keep each row's snippet, sys_id and shelfmark
  (`top_snippets`, `top_sys_ids`, `top_shelfmarks`) for the sheet.
- Docs: `docs/guides/SEARCH_RECALL_HARNESS.md` ("How to run it", "The development sample and the
  holdout", "Deciding a holdout question", "The blind review").
- Tests: `tests/test_search_recall.py` (each refusal, the overruns and the resume on the tiny
  index; the decision, the sheet and the score on runs written by hand).
