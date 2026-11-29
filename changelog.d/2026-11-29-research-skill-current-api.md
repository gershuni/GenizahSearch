## [Unreleased] -- The Cairo Genizah research skill follows the current public API (web, branch `claude/vibrant-khayyam-83f6e6`)

The published agent skill (`skills/cairo-genizah-research/`) had fallen behind the API it
drives. It now matches `docs/SEARCH_API.md`:

### Fixes
- **Every candidate showed "(unknown library)".** `format_output.py` read the library from a
  `metadata` object that search and parallels results never had; it now reads
  `library: {code, name}` (the name, else the code). The test fixtures had the same wrong shape
  and now have the real one.
- **A scholarly edition was labelled a snippet.** `text_source` has five values; `fgp_edition`
  and `pgp_edition` (an edition read with `version=`) now count as full text, as
  `pgp_transcription` does.
- **`browse.py --uid` sent no `sys_id`,** which the API requires, so it was always refused.
  `--sys-id` is now required and sent with the page locator (`--uid`, `--p-num`, `--fl-id`).
- **`stage.py` returned no candidates for a title, shelfmark or catalogue search,** and no
  error: those results name a manuscript and have an empty `uid`, and it merged by `uid`
  alone. It now merges them by `locator.sys_id`. A text match the server could not place
  on a page (`uid` null), which it also dropped, is now kept as its own candidate, never
  merged by `sys_id`: two in one manuscript may be different places.
- **`stage.py --responsa-options-json` did not exist,** though `SKILL.md` told a Responsa
  query to pass it, so that command stopped with a usage error. `stage.py` now takes it
  and sends it with every phrase; the drift guard checks that `stage.py` can send every
  search field.

### Added
- `search.py` / `stage.py`: `search_mode` `catalog` (stage also `fuzzy`), `--sources
  all|editions|automatic`, `--near-spellings`, `--no-translations` and `--criteria-json`.
  Combinations the server refuses are refused before sending, because a refused request
  still spends the daily budget; so are a `gap` below 0, over 10 (except Responsa) or over
  the absolute ceiling (Responsa too), and a `limit` over 100 (fuzzy: over 2000) or below 1.
  `browse.py` likewise refuses a `uid` that is not a page's, `p_num` below 1 and a
  `text_cap` outside 100..10000.
- `SKILL.md` says how to read a result whose page is not known: an edition hit with
  `page_identified: false` is browsed with `--version` alone (its `uid` is the edition's),
  and a page standing in for a match the server could not place is cited only if its
  text holds the match; otherwise the justification rests on the snippet. `stage.py` keeps each phrase's warnings.
- `browse.py --version fgp:<id>|pgp:<id>`: a scholarly edition's own text.
- `scripts/criteria.py`: `GET /api/criteria`, the manuscript features `filters.criteria`
  takes, on its own throttle bucket (`--keys-only`, `--criterion KEY`).
- `SKILL.md`, `references/api_contract.md`, `README.md`: the editions (`sources`,
  `edition.version`, `editions_unavailable`, `edition_not_found`), the catalogue search (its
  result fields, `catalog_unavailable`, and that a hit says what a catalogue calls a
  manuscript, never what it reads), what `title` and `shelfmark` search, manuscript features,
  both daily budgets (`daily_limit_reached`: stop and report), the error codes a script can
  meet (`invalid_filter_value` was never a code: `unresolvable_filter_value`), credits, and
  the ways in without scripts: the plain `/manuscript` pages, `/llms.txt` and the MCP server.

### The skill can no longer fall behind silently
`tests/test_skill_api_drift.py` reads the API's own definitions and fails when the skill does
not know them: the search modes, `sources`, parallels and library-filter values against the
request models; every request, filter and Responsa field against the scripts' parameters and
the skill's documents; every error code against SKILL.md's error table and every warning code
against its documents; the `text_source` values the serializer assigns against
`docs/SEARCH_API.md` and `format_output.py`; browse's `version` pattern, the details
sections, and the plain pages `/llms.txt` lists. A change that adds any of these now updates
the skill in the same PR. It found six gaps on its first run (`text_cap`, `works`,
`library_filter_mode`, the Responsa options, `internal_error`, two warnings, the Browse page),
now documented.

Tests: `tests/test_skill_requests.py`, `tests/test_skill_criteria.py` and
`tests/test_skill_api_drift.py` (new), and the library and edition cases in
`tests/test_skill_consumer.py`. Each fails when its fix is reverted, and the drift guard
fails on each of 19 simulated API and skill changes. Rebuild the skill ZIP
(`scripts/package_skill.py`) to distribute it.
