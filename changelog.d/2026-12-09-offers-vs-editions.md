## [Unreleased] -- The searches offered after an empty search, measured against the scholarly editions (ci, branch `claude/measure-offers-vs-editions`)

Tooling only; no product behaviour changes.

- `scripts/measure_offers_vs_editions.py` reuses the search recall harness's gold, split, cold variant lists, time limit and 60% coverage rule. On the `tune` split it draws phrases of 2, 3 and 5 words and passages of 8-10 words from the editions; the truth of each is the manuscripts whose edition holds it (an Exact search of the editions). Each offer (Exact, Variants Basic / Extended / Maximum, Fuzzy, Exact with Gap 10, one word dropped under three policies, and Parallels for passages) searches the automatic transcriptions restricted to those manuscripts, and is judged by manuscript: recall, the share of queries it rescues where Exact finds nothing true, precision at 10 and 50, rows and seconds.
