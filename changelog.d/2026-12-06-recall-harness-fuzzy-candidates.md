## [Unreleased] -- Search recall harness: two candidate variations of Fuzzy, measured beside the modes (ci, branch `claude/recall-harness-tune-compare-ab1a0e`)

Tooling only; nothing changes what the website, the desktop, the API or MCP offer.

- **Two candidates the harness can measure** (`shared/fuzzy_profiles.py`), behind
  `GENIZAH_RECALL_HARNESS_CANDIDATES=1` and named in `--modes`:
  - `fuzzy_maxshort` (`fuzzy-maxshort-v1`): Variants Maximum's spellings for a word under
    3 letters, Fuzzy's near spellings for the rest, word by word in a phrase;
  - `fuzzy_weighted` (`fuzzy-weighted-v1`): Fuzzy where the letter confusions the harness
    measured most often cost half an edit, with a budget of half an edit for a two-letter word.
- The engine asks for the active candidate where it takes Fuzzy's near spellings
  (`shared/search_engine.py`); with none active, which is always the case outside the
  harness, Fuzzy is unchanged. The candidates are not engine modes, so no request can name one.
- Docs: `docs/guides/SEARCH_RECALL_HARNESS.md` ("Candidate modes"), `docs/guides/ENV_VARS.md`.
- Tests: `tests/test_fuzzy_candidates.py` (what each finds on a small index, the switch, the
  cost table, and that the website, the API and MCP cannot reach either).
