# GenizahSearch - Claude Context

> This file provides context for AI assistants working on the GenizahSearch project.

## How to work here

**Start with `powershell -File scripts/init.ps1`.** (No PowerShell: `python scripts/init.py`.) It prints repo state,
the tracker's newest entry, recent `_tmp/` working notes, and every gate's exit code. Run it
instead of reading documentation to re-orient.

**When the user is asking a question, describing a problem, or thinking out loud, the
deliverable is your assessment — not a change.** Lead with the outcome: the first sentence
answers "what happened". Then stop.

**Before reporting progress, check each claim against a tool result from this session.**
Report only what you can point at evidence for, and say plainly when something is unverified.
"Tests pass" requires a test run in this session, not an inference from the diff.

**Write shell commands to a `.ps1` file and run the file** rather than composing long inline
commands. This is PowerShell 5.1: no `&&`, no ternary, and here-strings passed inline to a
native command get mangled. Use `git commit -F <file>` for commit messages.

**Keep the always-loaded files small.** `CLAUDE.md` and `docs/OPEN_ISSUES.md` are read every
session, so their size is a recurring cost; `scripts/check_docs.py` fails the build if either
passes its ceiling. When a ceiling is hit, split closed content into `docs/archive/` (private
repository) — never raise the number.

**A worktree never links to the main checkout's data.** Sessions run in
`.claude/worktrees/<name>`, which has none of the gitignored sidecars (`nli_data/`, `fgp_data/`,
`pgp_data/`, `fist_data/`, `blau_data/`). Never bridge that with a junction or symlink into
the main checkout: `git worktree remove --force` and `rm -rf` walk a junction as a directory, and
on 2026-11-04 that emptied the main checkout's `nli_data/` and `fgp_data/`. A session that needs a
sidecar copies it under `%LOCALAPPDATA%\GenizahSearchPro\data\<dir>\` (the path every
`shared/*_service.py` checks first) or points the service's env var at the main checkout's file
where one exists (`GENIZAH_FJMS_DB_PATH`; `docs/guides/ENV_VARS.md`). `scripts/init.ps1` warns on
any reparse point in a worktree; remove one with `cmd /c rmdir <link>`, never recursively.

## Project Overview

GenizahSearch is a collaborative research platform for the Cairo Genizah, featuring:
- **Web Application** (NiceGUI) - https://genizahsearch.com
- **Desktop Application** (PyQt6) - Windows executable
- **Supabase Backend** - Cloud database for user data

## Architecture

Two applications over one shared core: the NiceGUI web app (`web/`, with FastAPI serving
`/api/*`) and the PyQt6 desktop app (`genizah_app.py` + `desktop/`), sharing `shared/`. Read-only
reference data comes from Tantivy indexes and SQLite sidecars (`pgp.db`, `fjms_enrichment.db`,
`nli_crossref.db`, `fgp_transcriptions.db`; `joins.db` holds saved joins); Supabase (PostgreSQL)
holds the community data (auth, lists, corrections, comments, discoveries) and the PGP reference
tables that `pgp.db` is exported from. The full picture --
components by subsystem, the dependency rules and the tests that enforce them, who owns which
state, and a decision for every top-level directory and root file -- is
[`docs/architecture/OVERVIEW.md`](docs/architecture/OVERVIEW.md). The desktop installer carries
no research data: databases and the search index come only through the signed data list
([decision 0013](docs/decisions/0013-thin-installer.md)).

The **standalone** backend service (the separate `genizah-backend` process on port 8000, with its own database and routers) was removed in January 2026. All read-only reference data is now served from local SQLite sidecars. Supabase is retained only for community features (auth, corrections, lists, comments).

> **Note:** FastAPI itself is still live and load-bearing — NiceGUI's `app` *is* a FastAPI instance, and `/api/*` routes (image proxies, exports, and the public Search API) are registered as FastAPI routes (`web/api.py::init_api_routes`) plus a dedicated `FastAPI()` sub-app mounted at `/api` in `web/main.py`. "Removed" refers only to the standalone backend process, not the framework.

## Key Files

Where code and data live is documented once, in
[`docs/architecture/OVERVIEW.md`](docs/architecture/OVERVIEW.md) (components by subsystem with the
load-bearing modules named) and [`docs/architecture/DATA_LIFECYCLE.md`](docs/architecture/DATA_LIFECYCLE.md)
(one row per data artifact: producer, consumers, where its location is decided). Binding
decisions are one page each under [`docs/decisions/`](docs/decisions/README.md). The short version:
`web/main.py` and `genizah_app.py` are the entry points; `shared/` is what both apps share and
`genizah_core.py` is a permanent facade over it; the
`shared/*_service.py` modules own the SQLite sidecars; `web/safe_storage.py` is the chokepoint for
per-user web state; `shared/discovery_relation_matrix.py` is the only source of a rendered relation.

## Common Tasks

### Running the Web App
```bash
python -m web.main
```
Opens on port 8081 by default (`GENIZAH_PORT`); in dev it takes the next free port above it.

### Running the Desktop App
```bash
python genizah_app.py
```

## Important Conventions

1. **Hebrew RTL** - Many strings are in Hebrew, text is right-to-left
2. **Shelfmarks** - Manuscript identifiers like "T-S 12.123", "MS Heb c 57"
3. **sys_id** - Internal unique identifier for manuscripts
4. **fl_id** - Fragment/leaf identifier (e.g., "T-S 12.123.1r" for recto)
5. **library_code** - Abbreviated library identifier (e.g., "CUL", "JTS", "Oxford")
6. **Supabase Data API grants** - Every migration/provisioning script that creates a `public` table intended for `supabase-js`/PostgREST/GraphQL access must include explicit `GRANT` statements for the needed roles, in addition to RLS and policies. This is required for new projects from 2026-05-30 and existing projects from 2026-10-30.

## Data Files

### libraries.csv
Master metadata file for ~255,000 manuscript records.

**Structure:**
```csv
system_number,oxford_part_id,call_numbers,library_code,,,,titles_non_placeholder
```

| Column | Index | Description |
|--------|-------|-------------|
| system_number | 0 | Unique sys_id |
| oxford_part_id | 1 | Oxford part identifier (optional) |
| call_numbers | 2 | Pipe-separated shelfmark variants |
| library_code | 3 | Library abbreviation (CUL, JTS, etc.) |
| titles_non_placeholder | 7 | Hebrew title |

**Library Codes:** CUL (~128K), JTS (~30K), RNL (~17K), Oxford (~13K), Manchester (~12K), BL (~8K), AIU, Mosseri, Gaster, Halper, NLI, and others (see `genizah_core.LIBRARY_CODES`).

### joins.db (SQLite sidecar)
Stores saved puzzle/join documents in `joins_data/`.
- `join_documents` - Document records (id, title, notes, fragments_json, thumbnail_b64)
- `join_document_fragments` - Fragment index for reverse lookups (doc_id, fl_id, sys_id)

## Documentation

See `docs/DOCUMENTATION_INDEX.md` for full documentation structure:
- `docs/architecture/` - where code and data live (OVERVIEW.md, DATA_LIFECYCLE.md) -- authoritative
- `docs/decisions/` - the binding decisions, one page each
- `docs/guides/` - Developer guides
- `docs/specs/` - Technical specifications
- `CHANGELOG.md` - Full release history

Implementation plans (`docs/plans/`) and historical documents (`docs/archive/`) are kept in the
private repository.

## The private repository

Planning records, operations guides and research notes live in a separate private repository,
checked out beside the main checkout as `GenizahSearch-private`, with the same relative paths. Tests
find it through `GENIZAH_PRIVATE_DIR` or that sibling folder, and skip when it is absent. Never
copy its contents, people's names, machine paths, server details or owner quotes into this public
repository. Write planning notes there, never here. Its `docs/guides/REPOSITORY_LAYOUT.md` maps the
repositories and folders.

**History before 2026-11-10.** This repository's history begins on 2026-11-10.
- Commit ids from before then (in this file, `CHANGELOG.md` and the private plans) belong to the
  earlier repository and do not exist here.
- PR numbers belong to the repository that holds them. Numbering began again at #1 on 2026-11-10, so a
  number from before then names a different PR today.
- Work begun there is carried over as a patch on a new branch from `origin/master-main`, never merged,
  cherry-picked or rebased across. `REPOSITORY_LAYOUT.md` gives the steps.

## Code Style

- Python 3.11
- NiceGUI for web UI
- PyQt6 for desktop UI
- Type hints encouraged
- Hebrew comments are acceptable

## Environment Variables

**Full reference: [`docs/guides/ENV_VARS.md`](docs/guides/ENV_VARS.md)** — every var, its
default, and the reasoning behind the non-obvious ones. Read it before changing any of them.

Only the vars that change **what you do** are repeated here: the flags that decide whether a
surface exists at all. Every one is **necessary but NOT sufficient** — each is ANDed with a
fail-closed readiness check on its data, so a flag-ON/asset-missing window still hides cleanly.
Never treat a flag alone as proof a feature is live.

| Flag | Default | Gates | ANDed with |
|---|---|---|---|
| `DISCOVERY_ENABLED` | `false` — **but ON in production since 2026-08-08** | `/computed-identifications`, the browse connections panel | `web/discovery_assets.py::discovery_available()` |
| `ATLAS_PREVIEW_ENABLED` | `false` | `/atlas` + its data routes and nav link | `web/atlas_assets.py::atlas_preview_available()` |
| `PASSAGE_PARALLELS_ENABLED` | `false` | `method='passage'` on `/api/parallels` + the method selector | `web/passage_assets.py::passage_available()` |
| `PASSAGE_MULTI_WITNESS_ENABLED` | `false` | the Witnesses panel + `witnesses[]` on the API | `passage_available()` |
| `IDENTIFICATION_REVIEWS_ENABLED` | `true` | community identification reviews (beta) | — |
| `FGP_TRANSCRIPTIONS_ENABLED` | `true` | FGP transcriptions as a version-chooser source | presence of `fgp_data/` |
| `EDITIONS_SEARCH_ENABLED` | `false` | scholarly editions in the text search (`sources`, one result per page; also `editors`) | `<INDEX_DIR>/Editions` coherent (`shared/editions_search.py::check_generation`) |
| `CATALOG_TEXT_SEARCH_ENABLED` | `true` (both apps; only 0/false/no/off turn it off) | the web Catalog mode (`%`, near spellings), its offer under an empty text search, `search_mode='catalog'` (API, MCP); opened at startup; desktop Catalog mode | `web/catalog_assets.py::catalog_available()` -- `catalog_data/catalog_text.db` checked |
| `COMPOSITION_PHRASE_CANDIDATES_ENABLED` | `false` | Composition chunk method: phrase-ranked candidates read within a budget; `max_freq` counts pages holding the verified phrase (`shared/composition_phrase.py`) | — (main index only) |
| `SHELFMARK_TREE_ENABLED` | `true` | "Pick from the shelf", the place on the shelf and previous / next in shelf order on Browse, both apps; desktop also Go to (without the file Browse keeps the old order) | `web/shelfmark_tree_assets.py::shelf_tree_service()`, desktop `desktop/widgets/shelfmark_tree_picker.py::shelf_tree_service()` -- `shelfmark_tree_data/shelfmark_tree.db` opened and checked |
| `IMAGE_SCALE_ENABLED` | `true` | the scale bar and the measuring tool on the images of Browse and the Joins Lab, both apps, and of the desktop's Manuscript Viewer (`desktop/image_scale.py`); in the lab, both apps, Compare shows two at one scale (`desktop/joins_pair.py`), and also the line spacing beside the fragment's (`shared/line_spacing.py`): a mark, a sort, a filter; the Puzzle's fragments at true size, both apps (`shared/puzzle_true_size.py`); with `WORD_POSITIONS_ENABLED` too, a press on a line of writing in Browse (desktop: wherever Measure is) measures it (`web/components/line_measure.py`, `desktop/image_measure.py`) | per page: `shared/image_scale.py::page_photo_size` knows the photograph's size, and the image shown is that photograph (`web/static/js/image_scale.js`, `puzzle_true_size.js`); else no bar |
| `GAP_TOOL_ENABLED` | `true` | what fits in a gap, on Browse's image, both apps, and on the desktop's Manuscript Viewer and the Joins Lab's own fragment: how many letters, whether typed words fit, copies of words laid over it (`web/components/gap_tool.py`, `desktop/gap_tool.py`) | nothing: where the page's words have no places (or `WORD_POSITIONS_ENABLED` is off) the reader marks some writing to measure by |
| `WORD_POSITIONS_ENABLED` | `false` (desktop: on when unset) | Browse, both apps, and the website's Quick View: a word of the text shows its place on the image, and a place its word; with `IMAGE_SCALE_ENABLED`, "Extend the lines" in the Puzzle, both apps (`shared/puzzle_line_guides.py`), and in the Joins Lab's Compare | `shared/word_positions_service.py::is_available()` -- `word_positions_data/word_positions.db` present and checked |
| `READING_DIFFERENCES_ENABLED` | `true` | "Where the readings differ" on Browse, both apps: the words of the automatic reading on show that no other reading has, and each reading's word on a press (`shared/reading_differences.py`) | `WORD_POSITIONS_ENABLED` and `word_positions_service.is_available()`; per page, a Kraken reading of the same writing |
| `TEXT_CORRECTIONS_ENABLED` | `true` | corrections to MiDRASH's own transcriptions, applied where a text is read, in both apps: screen, every search, exports; the published text stays a version (`shared/text_corrections.py`). Any new reader of the main index's texts goes through the engine's searcher, never `plain` | `text_corrections_data/text_corrections.db` present and checked; per page, its text is the one that was corrected |
| `NEW_PAGES_ENABLED` | `true` | pages MiDRASH-v0.8 has no text of, with their reading as the page's text (`shared/new_pages.py`): added to the page map in memory, never to `browse_map.pkl` | the readings open (`NEW_READINGS_ENABLED` on the website), and `new_pages.db` the build their index was made with |
| `BLAU_DICTIONARY_ENABLED` | `true` | Blau's dictionary on `/browse` (click a word; several words are the expression search, once the 1.1.0 sidecar with its `tokens` table is deployed) | `shared/blau_service.py::BlauService.is_ready()` -- `blau_data/blau.db` present and checked |
| `LANE_DICTIONARY_ENABLED` | `true` | Lane's Lexicon, its own tab in the dictionary panel | `shared/arabic_service.py::ArabicService.is_ready()` -- `arabic_data/arabic.db` present and checked |
| `FRIEDMAN_DICTIONARY_ENABLED` | `false` — turned ON in production with v9.15.0, after the sidecar | Friedman's Judeo-Arabic dictionary, its own tab, with the expression search (a machine reading; the tab and Help say it may contain errors) | `shared/friedman_service.py::FriedmanService.is_available()` -- `friedman_data/friedman.db` present and checked |
| `WEB_PUZZLE_ENABLED` | `true` | the web Fragment Puzzle page | — |
| `MIDRASH_MSS_LINKS_ENABLED` | `true` | links to MiDRASH's search of full manuscripts (Paris, Vatican, Oxford) on its own site: home and search page lines and offer, Parallels Search link (`web/components/midrash_link.py`) | — (links only; nothing reads the site) |
| `MCP_ENABLED` | `false` | the public MCP server at `POST /mcp` (replaces the GPT; `integrations/mcp/README.md`) | the `/api/chatgpt` facade being registered |
| `MANUSCRIPT_INDEXING_ENABLED` | `false` | search engines indexing `/manuscript/<id>` and its `/text`; robots.txt, llms.txt, the sitemap (`MANUSCRIPT_SITEMAP_CHUNKS`). Also `withdraw`: **the only way back from on** (robots.txt stays open, every page noindex) | `web/manuscript_indexing.py` -- every source shown credited on the page (name, link, licence where recorded), none `exclude`d |
| `SEARCH_API_MODE` | `open` | the public API (`open`/`localhost-only`/`disabled`) | — |

The three `*_DICTIONARY_ENABLED` switches also take `editors`: served only to a signed-in editor or
admin, a preview before release (`shared/dictionary_switch.py`); `is_available()` stays the public answer.

Four more you will hit directly while working:

- `GENIZAH_STORAGE_SECRET` — **required** to run the web app anywhere (32+ characters, no
  fallback); `python -m web.main` exits at startup without it. On the server it must be set
  BEFORE deploying; changing it signs every web user out once.

- `GENIZAH_DISCOVERY_DATA_DIR` / `GENIZAH_PASSAGE_DATA_DIR` — dev/CI only, read ONCE at import.
  They select *which* directory is read; the loader still applies its full fail-closed contract.
  Leave unset in production.

## Testing

```bash
python scripts/run_local_tests.py
```

**Do not run the whole suite as one `pytest tests/` process.** Measured
2026-09-09: it was killed after 2h35m unfinished, its memory far past the
machine's RAM and its time spent paging. Nothing in this suite frees what it allocates, so the fix is bounded
process lifetime: `run_local_tests.py` splits the same selection into balanced
chunks of <=30 files across 4 disposable processes, using CI's own marker
expression. `-j N` changes the lane count; `--dry-run` prints the plan.

`pytest tests/some_file.py` for a single file is of course still fine.

One check is deliberately NOT in any routine run: the full verification of
`discovery-v5-REVIEW.db` (3.45 GB, 519,382 rows) used to cost 57 minutes per
run and is now behind `GENIZAH_VERIFY_REAL_ARTIFACT=1` plus its own script,
kept in the private repository, which FAILS rather than skips on missing
data. It is registered to run nightly (scheduler also kept in the private
repository), and run with `--expect-rows` before promoting any rebuilt artifact.

## Common Issues

1. **Search not working** - Check if Tantivy index exists in `Genizah_Index/`
2. **User data not syncing** - Check Supabase connection and credentials
3. **Images not loading** - NLI/Cambridge IIIF APIs may be down

## Documentation Maintenance (Important!)

**AI agents working on this codebase should keep documentation updated.**

### Open Issues Tracker (REQUIRED)

**`docs/OPEN_ISSUES.md`** lists every open defect, one line each, by priority and area, under a
stable ID (`GS-12`). Rebuilt 2026-10-25: the full text of each row is in `docs/ISSUE_DETAILS.md`,
and what is not a defect (deferred, debt, test gaps, ideas, owner tasks) is in `docs/BACKLOG.md`.
**Grep those two by ID; never read them whole.**

1. **At session start:** read the "Last Updated" line, the Summary and your area's rows.
2. **New defect:** a fragment in `docs/open_issues.d/` (see its README), never a row in the
   tracker: rows conflict across open PRs. `scripts/collect_open_issues.py --apply` gives it an ID.
3. **Fixed:** set the row's status to `✅ Fixed (YYYY-MM-DD, <sha>)`, then run
   `python scripts/archive_closed_issues.py --apply`: it moves the row and its details to
   `docs/archive/OPEN_ISSUES_ARCHIVE.md` in the private repository (~530 KB, grep only) and regenerates the counts.
4. **Never hand-edit a count:** the Summary is generated; `tests/test_open_issues_fragments.py`
   fails when it drifts, and `collect_open_issues.py --apply` repairs it. Cite issues by ID, never
   by line. The one-time split script is kept in the private repository; never re-run it.

### When to Update Docs

| If you change... | Update these docs |
|------------------|-------------------|
| Architecture/infrastructure | `CLAUDE.md`, `docs/architecture/OVERVIEW.md` (server steps: the deployment guide in the private repository) |
| Supabase schema (tables, RLS) | `docs/guides/SUPABASE_GUIDE.md` |
| Web app pages/components | `docs/architecture/OVERVIEW.md` |
| Environment variables | `CLAUDE.md`, `docs/guides/DEVELOPER_GUIDE.md` |
| Major features | a `changelog.d/` file, never `CHANGELOG.md` itself (see its README); `README.md` |
| **App version** | Run `python scripts/bump_version.py X.Y.Z` |

### Version Bumping (REQUIRED for releases)

Run the automated script — it updates all version files at once:
```bash
python scripts/bump_version.py 6.3.0          # apply changes
python scripts/bump_version.py 6.3.0 --dry-run # preview only
```

**Files updated automatically:** `version.py` (source of truth), `version_info.txt` (Windows EXE metadata), `CompileScriptGenizah.iss` (Inno Setup), `README.md` (header line).

**Manual steps after running the script:**
1. `python scripts/collect_changelog.py --apply` (folds `changelog.d/` in), then `CHANGELOG.md` — add `## [X.Y.Z]` section; `python scripts/collect_open_issues.py --apply` (folds `docs/open_issues.d/` in)
2. `CLAUDE.md` "Recently Changed" — add one-line entry
3. `README.md` "What's New" section — update feature description

### Before Finishing a Session

```bash
python scripts/check_docs.py
```

Fix any reported issues before committing.

### Outdated Terms to Avoid

- standalone `backend server` / `genizah-backend` service - Removed in Jan 2026 (NOTE: FastAPI the framework is still live — it serves `/api/*`; only the separate backend process was removed)
- `DATABASE_URL` - Replaced by `SUPABASE_URL`
- `port 8000` - Backend port no longer used

## Recently Changed

**One line per release. Full release notes live in [`CHANGELOG.md`](CHANGELOG.md)** — every
version below is a `## [X.Y.Z]` section there. Do not re-expand this list; it is loaded into
every session's context.

### Facts that outlive their release (keep these here)

- **v9.0.0 is CLOSED.** Its planning record and exit audit are in the private repository; read the
  audit there before planning discovery, passage-matching or REL-01 work.
- **Where code lives.** Search / metadata / variants / responsa / engines are in `shared/*.py`,
  not `genizah_core.py` (a facade, plus logging, language, config and other helpers). Desktop dialogs,
  widgets, and update-UI are in `desktop/*.py`. **Grep `shared/` and `desktop/`**, not just the
  old god-files. (v8.3.0 decomposition) Layout, ownership and the guard tests:
  [`docs/architecture/OVERVIEW.md`](docs/architecture/OVERVIEW.md).
- **The root alias stubs are GONE; the old names no longer resolve.** Twelve root modules moved in
  September 2026: `gui_threads`, `corrections_ui`, `corrections_client`,
  `supabase_corrections_client`, `filter_text_dialog`, `list_filter_dialog`, `column_filter_dialog`
  to `desktop/`; `sefaria_utils`, `pgp_tag_translations`, `unified_variants`, `lists_sync` to
  `shared/`; and the dev-server CLI to `scripts/server.py`. Each left a four-line stub at the old
  path while consumers were rewritten; Round 2 deleted all eleven (2026-09-21), and with them those
  basenames' exemption in `tests/test_dependencies_declared.py`. The same day
  `genizah_translations` moved to `shared/` with no stub. **Import `desktop.<name>` /
  `shared.<name>`** -- `import gui_threads` and `import genizah_translations` are now ImportErrors;
  `TRANSLATIONS` also still comes off the `genizah_core` facade.
  `tests/test_no_root_alias_stubs.py` fails any tracked file that still names one, which matters
  because one rewritten site sits inside `except ImportError` (`desktop/corrections_client.py` ->
  `desktop.supabase_corrections_client`) and would degrade a feature silently rather than raise.
- **LOCAL extractor is at `extraction_format_version` 4** (a maqaf, paseq or sof pasuq separates words). Libraries indexed before that need a
  manual **Re-index All**; there is no auto-flip (bulk re-extraction must never run from
  `__init__` or the UI thread).
- **`97` is the LOCAL "My Library" namespace, never a corpus prefix.** Corpus sys_ids are
  all `99` (255,723/255,723 in `libraries.csv`). Import from `shared/sys_id_patterns.py`:
  `CORPUS_SYS_ID_RE`, or `ANY_SYS_ID_RE` only where a LOCAL header can arrive. A lint
  fails CI on a hand-rolled one.
- **Still open:** the `Set-Cookie`-on-every-response Cloudflare BYPASS for ordinary page requests —
  see `docs/OPEN_ISSUES.md`. Partially mitigated 2026-08-13 (`ab064ff9`): static/immutable assets now
  bypass the session-cookie middleware and are cacheable; page HTML, APIs and auth are unchanged.
- **The parallels tool is Parallels Search / חיפוש מקבילות in both apps** since v12.0.0 (the
  desktop called it Composition Search, the website's page Find Parallels). Code, flags, settings
  keys and routes keep the old names (`composition_tab`, `COMPOSITION_*`, `/parallels`), and so do
  older docs and changelog entries; the website's run button still reads Find Parallels.

### Releases

Entries name modules, decisions and issue IDs, never pull request numbers: those belong to the private
development repository.

- **v13.0.0 — Improved transcriptions and rebuilt tools (2027-01-01)** — MiDRASH-Dicta beside MiDRASH-v0.8 (`readings.db`, `NEW_READINGS_ENABLED`), pages v0.8 has no text of, named Dicta (`new_pages.db`, `shared/new_pages.py`), corrections to MiDRASH's texts (`shared/text_corrections.py`), word places on the image (`WORD_POSITIONS_ENABLED`), where the readings differ, measuring and the gap tool; the Joins Lab, Browse by Identification, Community, Reading Desk, Help and What's New rebuilt; a manuscript is shown by its library's own shelfmark (`shared/shown_shelfmark.py`). Deploy: the code first, then PGP, the catalogue text, the readings, the corrections and the word places, then the two switches; purge the image cache before the second. BOTH: GitHub Release with the 13.0.0 installer; signed data list 4; offline-4. (web + desktop)
- **v12.7.0 — Search links and fixes (2026-12-17)** — the website links to MiDRASH's search of full manuscripts (Paris, the Vatican, Oxford) under the search box, after a search and under Parallels Search's text box (`shared/midrash_mss.py`, `web/components/midrash_link.py`, `MIDRASH_MSS_LINKS_ENABLED`, default on); a visitor's search goes before the public API's jobs, which leave one worker free (`web/research_jobs.py::api_engine`); Bodleian images only through the website's server as one named, slow, cached client (`shared/bodleian_images.py`, `/api/bodleian_image/`; GS-255 stays open until the Bodleian allows it); desktop letter-level search asks nothing for an empty My Library or while its index opens (`desktop/passage_offer.py::maybe_ask`), the scopes read "Genizah", "My Library" and "Genizah and My Library" (`desktop/search_scope.py::SCOPE_LABELS`), a default-scope setting. Deploy: code only; set `BODLEIAN_CONTACT` first. BOTH: GitHub Release with the 12.7.0 installer; data list unchanged (3); offline-3 gets the new installer. No web New Features! line, no new desktop bar; the version history has its entry. (web + desktop)
- **v12.6.0 — Results open at the hit (2026-12-16)** — opening a search or Parallels Search result scrolls its text so the hit sits a third of the way down: web Quick View and Browse (`web/first_hit.py`, `web/hit_marks.py`), desktop Manuscript Viewer and Browse (`desktop/widgets::scroll_to_first_match`, `desktop/browse_hit.py`); the hit is placed by its snippet's words (`shared/snippet_hit.py`), not the pattern's first match; Quick View marks a hit over a line break, Browse the `?highlight=` phrase whole; desktop Browse from a result keeps its marks. Deploy: code only. BOTH: GitHub Release with the 12.6.0 installer (also the desktop changes of 12.1.0-12.5.2); data list unchanged (3); offline-3 gets the new installer. No web New Features! line; the version history has its entry. (web + desktop)
**Older releases: the one-liners before v11.0.0 are in an archive file (private repository): this list keeps the last three releases, and each release moves the oldest out (2026-11-17). v8.5.2 and older (SEED-006 back to v7.7.x) are in [`CHANGELOG.md`](CHANGELOG.md) only.**
They were one-line duplicates of sections that file already carries in full, and nothing
in them changes how you work today. If you need one, grep the changelog for its version.
