# GenizahSearch - Open Issues

> **Last Updated:** 2026-12-31 (archived GS-106). 199 open: P1 0, P2 32, P3 167.

One line per open defect, by priority and area. The full text of every row is in
[`ISSUE_DETAILS.md`](ISSUE_DETAILS.md) under its ID: **grep `GS-<n>` there, never read it
whole.** What is not a defect -- deferred defects, code debt, test gaps, ideas, server and
owner tasks -- is in [`BACKLOG.md`](BACKLOG.md). Closed history: the issue archive (kept in
the private repository; grep only).

- **New defect:** a fragment in [`open_issues.d/`](open_issues.d/README.md), never a row here;
  `python scripts/collect_open_issues.py --apply` gives it the next ID and folds it in.
- **Fixed:** set its status to `✅ Fixed (YYYY-MM-DD, <sha>)`, then
  `python scripts/archive_closed_issues.py --apply` moves the row and its details to the archive.
- **Rewrite:** edit the row here and its section in `ISSUE_DETAILS.md`.
- **Cite** an issue by its ID (`GS-12`), never by line number.
- **Status:** ❌ Open (or partly fixed) · ⏳ needs a check (live server, real data, the owner) ·
  ⏸ deferred. The Summary is generated; CI fails when it, an order or a heading drifts
  (`python scripts/collect_open_issues.py --check`; `--apply` repairs it).

## Summary

| Area | P1 | P2 | P3 | Total |
|------|------|------|------|------|
| Search | 0 | 4 | 23 | 27 |
| Browse and viewer | 0 | 3 | 9 | 12 |
| Desktop app | 0 | 4 | 42 | 46 |
| Website | 0 | 7 | 34 | 41 |
| API and AI | 0 | 2 | 2 | 4 |
| Discovery | 0 | 2 | 11 | 13 |
| Accounts and community | 0 | 6 | 25 | 31 |
| Data and sidecars | 0 | 2 | 14 | 16 |
| Build, CI and tests | 0 | 1 | 5 | 6 |
| Documentation | 0 | 0 | 1 | 1 |
| Server and operations | 0 | 1 | 1 | 2 |
| **Total** | **0** | **32** | **167** | **199** |

## P1 - Critical

_None open._

## P2 - Medium

### Search

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-1](ISSUE_DETAILS.md#gs-1) | Responsa star search on a format-1 index: the page-break step still loads up to 2,000 whole-manuscript documents, and above 2,000 skips page-break matches (N+), until a format-2 index is live | `shared/search_engine.py::_crossing_hits`, `_responsa_crossings`; `shared/config.py` (`RESPONSA_STAR_AGGREGATE_LIMIT`) | 2026-10-21 | ❌ Partly fixed |
| [GS-2](ISSUE_DETAILS.md#gs-2) | My Library is not restricted by search-within | `shared/search_engine.py::_query_local_index` | 2026-10-04 | ❌ Open |
| [GS-3](ISSUE_DETAILS.md#gs-3) | A cut-off line-break step stays cut off in combinations | `shared/search_engine.py::_execute_line_break_search` | 2026-10-04 | ❌ Open |
| [GS-4](ISSUE_DETAILS.md#gs-4) | Bare-word search misses a word with a bracket INSIDE it (`ש[לום`) | `shared/search_engine.py::_add_bracket_variants`, the `orig_match_missing` drop in `execute_search` | 2026-09-30 | ❌ Open |

### Browse and viewer

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-6](ISSUE_DETAILS.md#gs-6) | Browse's page-text fetch ignores the source, so a folio can show its V0.7 copy (even over a fuller V0.8) under a 'V0.8' label | `shared/search_engine.py::get_full_text_by_id` (used by `get_browse_page`, `get_full_manuscript`, `page_texts`); `web/components/version_selector.py`; `web/pages/browse.py` (Reading Desk chooser) | 2026-08-14 | ❌ Partly fixed |
| [GS-7](ISSUE_DETAILS.md#gs-7) | When the NLI fetch fails for a manuscript with no stored manifest, the viewers still say 'No images available' | `shared/metadata_manager.py::enrich_metadata`; `desktop/viewers.py::set_page`, `desktop/reading_desk_images.py`; `web/static/manuscript_viewer.js` | 2026-04-26 | ❌ Partly fixed |
| [GS-8](ISSUE_DETAILS.md#gs-8) | Offline, Browse does not reload cached Cambridge (CUDL) and JTS (Figgy) images: their manifests are cached only in memory | `shared/metadata_manager.py::fetch_external_iiif_data` (`_external_iiif_cached`, 6 h, 256 entries), `enrich_metadata`; `desktop/image_loader.py::cache_path_for` | 2026-04-26 | ❌ Partly fixed |

### Desktop app

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-10](ISSUE_DETAILS.md#gs-10) | The `*` search-hit marker is in-band, so a literal asterisk in source text is still ambiguous | `desktop/widgets/__init__.py::mark_pattern_hits`, `desktop/result_dialog.py::_htmlify` | 2026-09-03 | ❌ Open |
| [GS-12](ISSUE_DETAILS.md#gs-12) | Desktop Lab Mode composition silently ignores Focus Search | `genizah_app.py::run_composition` (Lab branch), `desktop/gui_threads.py::LabCompositionThread` | 2026-09-03 | ❌ Open |
| [GS-16](ISSUE_DETAILS.md#gs-16) | A disabled button with an inline `background-color` does not look disabled | `genizah_app.py:6671-6673` (`btn_search`), `:6755`, repo-wide pattern | 2026-08-19 | ❌ Open |
| [GS-17](ISSUE_DETAILS.md#gs-17) | Desktop Browse tab: three toolbars reported dark in bright mode; the named cause is no longer found in the source | `genizah_app.py` (Browse-tab toolbar construction) | 2026-05-18 | ⏳ Needs a check |

### Website

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-358](ISSUE_DETAILS.md#gs-358) | Stop in Parallels Search promises partial results and leaves none | `web/pages/parallels.py` (the label under Stop, `run_search`), `web/research_jobs.py::IsolatedEngine._wait_for` | 2026-12-27 | ❌ Open |
| [GS-340](ISSUE_DETAILS.md#gs-340) | An NLI outage reads as a missing image, for good | `web/api.py` (`/api/nli_image/{fl_id}`, `/api/nli_image_by_sysid/{sys_id}`, Cambridge's fallback to NLI), `web/static/manuscript_viewer.js::handleImageError` | 2026-12-21 | ⏳ Needs a check: fixed on the branch `claude/nli-outage-503`; check on the live site after its deploy |
| [GS-18](ISSUE_DETAILS.md#gs-18) | Visual Similarity / Joins Lab thumbnails of manuscripts nobody opened come up blank, and different ones on each redraw | `web/api.py::fetch_fl_ids_from_nli`, `web/nli_image_store.py` | 2026-10-21 | ❌ Partly fixed |
| [GS-19](ISSUE_DETAILS.md#gs-19) | /browse page change still rebuilds the whole content area in Phase B to fill its placeholders | `web/pages/browse_enrichment.py::load_enrichment`, `web/pages/browse.py::update_content` | 2026-10-21 | ❌ Partly fixed |
| [GS-20](ISSUE_DETAILS.md#gs-20) | Website restart can set off reload loops from open pages; backoff shipped 2026-10-21, saturation case and live check remain | `web/static/js/reconnect_backoff.js`, `web/reconnect_backoff.py`, `web/framework_patches.py::_record_handshake`, `_patch_handshake_counter` | 2026-10-21 | ❌ Partly fixed |
| [GS-22](ISSUE_DETAILS.md#gs-22) | Cloudflare caches no page HTML: pages, the atlas manifest and 404s still get a re-signed Set-Cookie (_validate_session_id marks every session modified); crawler files, /manuscript, assets and image routes are fixed | `web/framework_patches.py::_validate_session_id`, `_skips_session`, `_CacheSafeRequestTrackingMiddleware` | 2026-07-30 | ❌ Partly fixed |
| [GS-23](ISSUE_DETAILS.md#gs-23) | Web Joins Lab grid thumbnails for CUL/Manchester/JTS go to the NLI proxy until the breaker opens (3 failures); proxy has no provider fallbac | `web/components/candidate_grid.py::build_thumbnail_url`, `web/api.py::nli_image_by_sysid` | 2026-06-21 | ❌ Open |

### API and AI

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-24](ISSUE_DETAILS.md#gs-24) | method='passage' single-text parallels exceeds its 30 s ceiling on 51-100 char inputs and returns no hits through the public endpoint | `shared/passage_search.py`, `shared/passage_policy.py`, `web/search_api.py` | 2026-09-08 | ⏳ Needs a check |
| [GS-25](ISSUE_DETAILS.md#gs-25) | Multi-witness passage parallels is non-deterministic in latency: the identical payload returned 198 results once, then nothing within 120 s | `shared/passage_parallels.py::PassageSearcher`, `web/search_api.py` witnesses path | 2026-09-08 | ⏳ Needs a check |

### Discovery

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-26](ISSUE_DETAILS.md#gs-26) | The discovery matcher never searched the HTR text of the 18,982 corpus pages whose search text was swapped for an FGP/PGP transcription | `same_work_spike/.../mapv2_stage0.py`, `scripts/attach_htr_realignment.py` | 2026-09-01 | ❌ Open |
| [GS-27](ISSUE_DETAILS.md#gs-27) | `/computed-identifications` costs ~2 s and only ~0.9 s is accounted for | `web/pages/findings.py::_fetch_approved_review_map`, `_populate_facets` (facet cascade) | 2026-08-19 | ❌ Open |

### Accounts and community

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-28](ISSUE_DETAILS.md#gs-28) | List sync: an edit made during an upload can settle differently from the same edit made just after it, losing a website entry | `shared/lists_sync.py`; `tests/list_sync_scenarios.py` (invariant 14) | 2026-10-25 | ❌ Open |
| [GS-30](ISSUE_DETAILS.md#gs-30) | Hardening follow-up (community data) | `supabase_setup.sql` | 2026-10-20 | ❌ Open |
| [GS-31](ISSUE_DETAILS.md#gs-31) | Hardening follow-up (joins policies) | `docs/guides/SUPABASE_GUIDE.md` | 2026-10-20 | ❌ Open |
| [GS-33](ISSUE_DETAILS.md#gs-33) | Admins cannot see or un-hide another user's hidden discovery, and both apps report success | `supabase_setup.sql` discoveries SELECT policy | 2026-09-25 | ❌ Open |
| [GS-34](ISSUE_DETAILS.md#gs-34) | The `/corrections` Review tab only works for admins: reviewers and editors cannot approve or reject someone else's correction | `web/pages/corrections.py` (Review tab), `supabase_setup.sql` corrections UPDATE policy | 2026-09-25 | ❌ Open |
| [GS-35](ISSUE_DETAILS.md#gs-35) | A resubmitted identification review replaces the published one: it disappears until approved again, and the earlier text is lost | `scripts/create_identification_reviews_beta.sql:201-217` | 2026-09-25 | ❌ Open |

### Data and sidecars

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-276](ISSUE_DETAILS.md#gs-276) | FGP transcriptions that keep their PDF text show boxes or wrong symbols for letters | `fgp_data/inventory/fgp_transcriptions.candidate.db` (rows with `text_source` `pdf_rtl` / `original`); FGP text pipeline, gates 3-4 | 2026-10-27 | ❌ Partly fixed (2026-10-27, 3d62c5ad, 29fd499f) |
| [GS-268](ISSUE_DETAILS.md#gs-268) | FGP rows that still carry PDF text (no Word/line source, or held at gate 3: ~3,611) lose the text before a gershayim, catchwords and line breaks | `fgp_data/fgp_transcriptions.db` (`text_source='pdf_rtl'`); `scripts/fgp_gate3_text_pipeline.py` (held rows keep today's text) | 2026-10-25 | ❌ Partly fixed |

### Build, CI and tests

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-363](ISSUE_DETAILS.md#gs-363) | orjson advisories ignored in the dependency audit; the website still runs the affected code | `.github/workflows/dependency-audit.yml` (`--ignore-vuln`), `requirements-lock.txt` (`orjson==3.11.7`) | 2026-12-21 | ❌ Open |

### Server and operations

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-289](ISSUE_DETAILS.md#gs-289) | A forced worktree removal walks junctions into the main checkout's data folders | `.claude/worktrees/*` cleanup (`git worktree remove --force`, `rm -rf`); `scripts/init.ps1`, `scripts/check_worktree_links.ps1` | 2026-11-04 | ❌ Open |

## P3 - Low Priority

### Search

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-364](ISSUE_DETAILS.md#gs-364) | Nine editions write alef-lamed as one sign, and the search does not find those words | `shared/editions_indexer.py::search_fold` | 2026-12-30 | ❌ Open |
| [GS-354](ISSUE_DETAILS.md#gs-354) | One word at a line's start or end is missed where a mark is attached to it | `shared/indexer.py::_extract_position_fields`, `shared/search_engine.py::_POSITION_FIELDS` | 2026-12-24 | ❌ Open |
| [GS-311](ISSUE_DETAILS.md#gs-311) | A Fuzzy search of a common word with the scholarly editions shows its first rows only after the whole editions leg | `shared/editions_preview.py::GroupedPrefix` (needs the editions leg's rows, all of them), `shared/search_engine.py::_FuzzyMatcher` | 2026-11-25 | ❌ Open |
| [GS-39](ISSUE_DETAILS.md#gs-39) | Responsa: a star word holding Hebrew punctuation is not refused | `shared/responsa_match.py::_TOKEN_RE`, `refuse_unsupported_stars` | 2026-10-23 | ❌ Open |
| [GS-40](ISSUE_DETAILS.md#gs-40) | Responsa: a bracket group holding only a quote between two words blocks the sequence | `shared/responsa_match.py::_separator` | 2026-10-23 | ❌ Open |
| [GS-41](ISSUE_DETAILS.md#gs-41) | Responsa: a My Library-only search's downgrade carries no effective options | `shared/search_engine.py` | 2026-10-22 | ❌ Open |
| [GS-42](ISSUE_DETAILS.md#gs-42) | Regex mode `מאמ\w* קור\w*` returned 0 rows on the real index | `shared/regex_prefilter.py::build_candidate_query`; `shared/search_engine.py::_regex_candidate_query` | 2026-10-22 | ⏳ Needs a check |
| [GS-43](ISSUE_DETAILS.md#gs-43) | A page filed under several manuscripts is shown under whichever copy the index returns first; a rebuild changes manuscript counts | `shared/search_engine.py::_deduplicate` | 2026-10-22 | ❌ Open |
| [GS-44](ISSUE_DETAILS.md#gs-44) | Exact/Variants/Fuzzy over whole manuscripts: a crossing from an earlier page can hide the next page's own | `shared/search_engine.py::_cross_page_spans` (the break loop, without `page_start`) | 2026-10-22 | ❌ Open |
| [GS-45](ISSUE_DETAILS.md#gs-45) | Exact (whole words) misses a phrase with four or more stray tokens between its words | `shared/search_engine.py::build_phrase_candidate_query` (`_PHRASE_EXTRA_SLOP = 3`) | 2026-10-21 | ❌ Open |
| [GS-46](ISSUE_DETAILS.md#gs-46) | Exact (`literal`) never finds a whole-word token outside its bracket variants (`אב[[`, `א'ב'`) | `shared/search_engine.py::_add_bracket_variants` | 2026-10-20 | ❌ Open |
| [GS-47](ISSUE_DETAILS.md#gs-47) | Shelfmark resolver: `normalize_shelfmark` glues numbers across `=`, so `… Ms. Heb. 577.10.6=04` resolves to `577.10.60=4` | `shared/browse_map_utils.py::normalize_shelfmark`, `metadata_manager.py::resolve_system_by_shelfmark` | 2026-10-18 | ❌ Open |
| [GS-48](ISSUE_DETAILS.md#gs-48) | Shelfmark resolver: a named library with nothing matching keeps today's answer, which can be another library's record | `shared/catalog_shelfmark.py::named_library_exact`, resolve_many | 2026-10-18 | ❌ Open |
| [GS-49](ISSUE_DETAILS.md#gs-49) | Shelfmark resolver: T1's dotless rule and number gluing keep other shelfmarks inside a named library | `shared/catalog_shelfmark.py::named_library_exact`, `metadata_manager.py::resolve_system_by_shelfmark` | 2026-10-18 | ❌ Open |
| [GS-50](ISSUE_DETAILS.md#gs-50) | Shelfmark resolver: `Gaster Ms. 1201.17` does not offer the stub that stores `GASTER 1201.17` | `shared/catalog_shelfmark.py::named_library_exact` (whole-input key) | 2026-10-18 | ❌ Open |
| [GS-51](ISSUE_DETAILS.md#gs-51) | Catalogue-form fallback (T2): the numeric check of its older keys sees only the variant the index kept | `shared/catalog_shelfmark.py::resolve_many` (`fits`, keys `a`/`b`/`r`/`c`/`d0`) | 2026-10-18 | ❌ Open |
| [GS-52](ISSUE_DETAILS.md#gs-52) | The shelfmark index is never rebuilt when NLI-cache shelfmarks arrive after its first build | `shared/metadata_manager.py::_get_shelfmark_index` | 2026-10-18 | ❌ Open |
| [GS-53](ISSUE_DETAILS.md#gs-53) | A per-call `regex` timeout aborts the whole desktop search instead of cutting that document off | `shared/search_engine.py::execute_search` per-hit handlers, `desktop/gui_threads.py::SearchThread.run` | 2026-10-12 | ❌ Open |
| [GS-54](ISSUE_DETAILS.md#gs-54) | A letter-level search the website stopped is shown badly on /parallels | `web/pages/parallels.py` (passage dispatch); `shared/passage_parallels.py::search_composition_logic` | 2026-10-07 | ❌ Open |
| [GS-55](ISSUE_DETAILS.md#gs-55) | Numbered-line syntax (`L1:word`) misses near spellings in Fuzzy and Variants | `shared/search_engine.py::execute_search` (L{n}: block), `shared/indexer.py::_validate_position_match` | 2026-10-04 | ❌ Open |
| [GS-57](ISSUE_DETAILS.md#gs-57) | One Regex pattern can match differently on the desktop and on the website | `shared/search_regex.py` (in-process `regex` module; website workers use stdlib `re`) | 2026-09-28 | ❌ Open |
| [GS-58](ISSUE_DETAILS.md#gs-58) | Lab Mode ignores Regex mode | `shared/lab_engine.py::lab_search`; `web/pages/search.py`; `desktop/gui_threads.py::LabSearchThread` | 2026-09-28 | ❌ Open |
| [GS-59](ISSUE_DETAILS.md#gs-59) | Shelfmark/Title search for an 'R <space>' shelfmark (e.g. Mosseri 'R 15', Turin 'R II 5') still runs as a Responsa search; parse_query_syntax ignores the current mode and R_SHELFMARK_RE guards only the homepage box | `shared/search_engine.py::parse_query_syntax`, `shared/search_mode_signs.py::split_mode_sign`; `genizah_app.py::start_search`; `web/pages/search.py` (`on_query_input_change`, `execute_search`); `web/home_query.py::R_SHELFMARK_RE` | 2026-09-25 | ❌ Partly fixed |

### Browse and viewer

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-370](ISSUE_DETAILS.md#gs-370) | An edition with page headings stays whole where its parts match no image | `shared/fgp_page_headings.py::places` | 2026-12-31 | ❌ Open |
| [GS-362](ISSUE_DETAILS.md#gs-362) | An article in Tarbiz, Zion, Pe'amim or Cathedra is dated by the year its journal began | `web/components/bibliography_dialog.py`, `desktop/dialogs_scholarly.py`, `shared/manuscript_record.py`, `shared/export_dossier.py` | 2026-12-29 | ❌ Open |
| [GS-322](ISSUE_DETAILS.md#gs-322) | A metadata-only Katz page shows the other side's scan for a moment | `web/components/image_resolution.py` (the `katz_idx = page_idx` fallback) | 2026-11-29 | ❌ Open |
| [GS-320](ISSUE_DETAILS.md#gs-320) | Browse and the API show the locator's FL id as the page's NLI image id | `web/pages/browse.py` (the details panel's "FL ID"), `shared/search_serializer.py::_build_browse_image` (`sources[].fl_id`) | 2026-11-28 | ❌ Open |
| [GS-300](ISSUE_DETAILS.md#gs-300) | The Reading Desk's image toolbar turns an image only in quarter turns (no fine-rotation control) | `web/pages/browse_desk_images.py::_toolbar` (`window.rdRotate`, +/-90) | 2026-11-18 | ❌ Partly fixed |
| [GS-61](ISSUE_DETAILS.md#gs-61) | Browse: a paged deep-link URL still carries `highlight`, so a reload lets the NEW folio claim the search phrase | `web/pages/browse.py::_update_browser_url` (877-906), _search_scope_phrase (835-859) | 2026-09-03 | ❌ Open |
| [GS-62](ISSUE_DETAILS.md#gs-62) | `switchImageCredit()` updates the FIRST `data-role="image-credit"` node in the document — a hidden earlier Advanced View, not the open one | `web/static/manuscript_viewer.js::switchImageCredit`; `search_results.py::open_advanced_dialog` | 2026-09-03 | ❌ Open |
| [GS-64](ISSUE_DETAILS.md#gs-64) | FGP alignment can land on an adjacent folio for Toronto `990001996710205171` | `shared/fgp_service.py::_select_fgp_editions_by_similarity`, _content_similarity | 2026-06-22 | ❌ Open |
| [GS-65](ISSUE_DETAILS.md#gs-65) | The displayed image does not match the V0.8 / FGP text on some manuscripts (NLI `990035100760205171`, Columbia `990001372620205171`) | `web/api.py::fetch_fl_ids_from_nli`; desktop fl_ids by position | 2026-06-22 | ❌ Open |

### Desktop app

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-367](ISSUE_DETAILS.md#gs-367) | All pages does not ask again for the image list of a manuscript of one volume | `desktop/all_pages.py::_fetch_lists` | 2026-12-30 | ❌ Open |
| [GS-361](ISSUE_DETAILS.md#gs-361) | Browse forgets a version chosen before the manuscript's details arrive | `genizah_app.py::on_browse_enriched_loaded`, `desktop/edit_mode.py::page_drawn` | 2026-12-29 | ❌ Open |
| [GS-356](ISSUE_DETAILS.md#gs-356) | An older puzzle published from the website opens with JTS's, Manchester's and Mosseri's fragments too small and out of place | `shared/puzzle_model.py::count_on`, `desktop/puzzle.py::_on_image_loaded`, `web/pages/puzzle.py::addFragment` | 2026-12-27 | ❌ Open |
| [GS-346](ISSUE_DETAILS.md#gs-346) | In Browse, Edit over View All or on the Reading Desk files the whole text as one page's correction | `genizah_app.py::GenizahGUI._browse_toggle_edit_mode`, `genizah_app.py::GenizahGUI._browse_save_correction` | 2026-12-23 | ❌ Open |
| [GS-348](ISSUE_DETAILS.md#gs-348) | Enter in the search box starts a search while Search is off | `genizah_app.py::GenizahGUI.toggle_search`, `desktop/index_download.py::mark_no_index` | 2026-12-23 | ❌ Open |
| [GS-349](ISSUE_DETAILS.md#gs-349) | A Re-index in place that is cancelled or fails turns Search back on with no index open | `genizah_app.py::GenizahGUI.on_index_cancelled`, `genizah_app.py::GenizahGUI.on_index_error`, `genizah_app.py::GenizahGUI._end_index_build` | 2026-12-23 | ❌ Open |
| [GS-350](ISSUE_DETAILS.md#gs-350) | The rebuild question says searching keeps working when no index is open | `genizah_app.py::GenizahGUI._index_build_question`, `shared/index_swap.py::plan_build` | 2026-12-23 | ❌ Open |
| [GS-351](ISSUE_DETAILS.md#gs-351) | A first index install stopped between its two steps loses its browse map | `shared/index_swap.py::recover_index_dirs`, `shared/index_swap.py::swap_in_staged_index` | 2026-12-23 | ❌ Open |
| [GS-352](ISSUE_DETAILS.md#gs-352) | Two Lab rebuilds can run at once, and the first then fails with a file error | `genizah_app.py::LabPanel.run_rebuild`, `shared/lab_engine.py::LabEngine.rebuild_lab_index` | 2026-12-23 | ❌ Open |
| [GS-353](ISSUE_DETAILS.md#gs-353) | The Lab's letter weights are saved before its rebuild starts, so an interrupted rebuild leaves them out of step with the Lab index | `shared/lab_engine.py::LabEngine.rebuild_lab_index`, `genizah_core.py::calculate_smart_weights` | 2026-12-23 | ❌ Open |
| [GS-341](ISSUE_DETAILS.md#gs-341) | Turning the page or the volume in Browse fetches none of the new page's corrections or versions | `genizah_app.py::GenizahGUI._browse_refresh_pgp_for_page`, `genizah_app.py::GenizahGUI._check_document_community_status` | 2026-12-22 | ❌ Open |
| [GS-344](ISSUE_DETAILS.md#gs-344) | My Library's commit retry can record a batch without a writer thread's pages | `shared/local_indexer.py::LocalIndexer._commit_writer_with_retry` | 2026-12-22 | ❌ Open |
| [GS-345](ISSUE_DETAILS.md#gs-345) | A seam build tried again after a refused commit keeps the bar at 95 % and its time estimate grows | `shared/index_build_progress.py::BuildClock`, `desktop/index_rebuild_bar.py::progress_line`, `shared/indexer.py::Indexer._build_seams_retried` | 2026-12-22 | ❌ Open |
| [GS-335](ISSUE_DETAILS.md#gs-335) | Clear all in the refinement strip turns off "Only results with all terms" but keeps it hiding rows | `genizah_app.py::_clear_refinement_chain`, `_apply_all_terms_filter_and_rerender`; `desktop/result_view.py::rules_from_window` | 2026-12-10 | ❌ Open |
| [GS-331](ISSUE_DETAILS.md#gs-331) | An NLI image whose transfer breaks after the headers never opens the NLI breaker | `desktop/image_loader.py::ImageLoaderThread._download_bytes` | 2026-12-06 | ❌ Open |
| [GS-313](ISSUE_DETAILS.md#gs-313) | The result viewer's previous / next stops at the loaded rows | `genizah_app.py::show_full_text_for_result`, `_collect_sorted_results` | 2026-11-27 | ❌ Open |
| [GS-314](ISSUE_DETAILS.md#gs-314) | A column sort orders only the loaded rows | `genizah_app.py` results table (`setSortingEnabled(True)`), `load_next_batch` | 2026-11-27 | ❌ Open |
| [GS-315](ISSUE_DETAILS.md#gs-315) | Export says "Nothing to export" without saying why when only loading rows are ticked | `genizah_app.py::export_results`, `_results_to_export` | 2026-11-27 | ❌ Open |
| [GS-317](ISSUE_DETAILS.md#gs-317) | Other desktop windows still wait for a worker on the UI thread, then terminate it | `desktop/join_workbench.py` (`_stop_search`, `do_search`, `closeEvent`), `desktop/puzzle.py::closeEvent`, `desktop/result_dialog.py` (`on_metadata_loaded`, `_teardown_workers`), `desktop/viewers.py::_preload`, `desktop/catalog_search.py::stop` | 2026-11-27 | ❌ Open |
| [GS-309](ISSUE_DETAILS.md#gs-309) | A search that reuses a terminated worker's thread id can lose its user-work mark | `shared/background_work.py::user_work_started` | 2026-11-23 | ❌ Open |
| [GS-295](ISSUE_DETAILS.md#gs-295) | A saved Catalog search shows the Exact marker in the history menu | `genizah_app.py::GenizahGUI._MODE_CHARS`, `GenizahGUI._add_history_menu_item` | 2026-11-18 | ❌ Open |
| [GS-296](ISSUE_DETAILS.md#gs-296) | A search-within step records the mode shown when the results arrive, not the one searched | `genizah_app.py` (`_combo_step_mode(self.mode_combo.currentIndex())` where the refinement step is built; `_apply_run_params`) | 2026-11-18 | ❌ Open |
| [GS-291](ISSUE_DETAILS.md#gs-291) | A list upload racing the user's edits can fail with "dictionary changed size during iteration" | `shared/lists_sync.py` (the upload's `try` block, `logger.error(f"Error syncing to cloud: {e}")` near line 1196); `tests/test_list_sync_identity.py::test_an_auto_upload_racing_the_user_on_another_thread_succeeds` | 2026-11-05 | ❌ Open |
| [GS-285](ISSUE_DETAILS.md#gs-285) | Opening "Search only in..." loses a library restriction handed over from the Catalog tab | `desktop/dialogs_filter.py::PreSearchFilterDialog._get_current_filter_dict` | 2026-11-01 | ❌ Open |
| [GS-67](ISSUE_DETAILS.md#gs-67) | Quit still waits, at interpreter exit, for an NLI request in flight on the shared metadata executor | `shared/metadata_manager.py` (nli_executor, line 289); `genizah_app.py::_stop_meta_loader_for_close` | 2026-10-20 | ❌ Open |
| [GS-68](ISSUE_DETAILS.md#gs-68) | Desktop Excel export: a search-within whose completion step Stop interrupted exports the plain count | `genizah_app.py::export_results` (`_run_left_matches_out()`), the refinement chain | 2026-10-20 | ❌ Open |
| [GS-69](ISSUE_DETAILS.md#gs-69) | The Quoted texts dialog (old Filter Text) is wider than a small screen at 300% scaling | `desktop/filter_text_dialog.py::FilterTextDialog` (the Sefaria buttons row and the intro label) | 2026-10-14 | ❌ Open |
| [GS-70](ISSUE_DETAILS.md#gs-70) | Desktop viewer runs a scholar's own Regex highlight pattern through plain `re` on the UI thread with no bound | `desktop/widgets/__init__.py::mark_pattern_hits`, `desktop/result_dialog.py`, `genizah_app.py` | 2026-10-12 | ❌ Open |
| [GS-71](ISSUE_DETAILS.md#gs-71) | Desktop Joins Lab searches at the main window's pair count | `desktop/variant_run_settings.py::basic_changes_searcher`, `desktop/join_workbench.py` | 2026-10-07 | ❌ Open |
| [GS-72](ISSUE_DETAILS.md#gs-72) | Desktop: Copy file name / Copy file location give no confirmation, and Save Manuscript, Import List and list export always open in the Reports folder | `genizah_app.py` (copy actions, Save Manuscript, Import List, `_get_default_save_folder`); `desktop/file_actions.py::copy_file_location`; `desktop/list_export.py` | 2026-10-06 | ❌ Partly fixed |
| [GS-73](ISSUE_DETAILS.md#gs-73) | My Library: a cut-off search with no matches offers the Genizah corpus as if My Library had none | `genizah_app.py::on_search_finished` (24157), `::_update_local_scope_strip` (22964) | 2026-10-06 | ❌ Open |
| [GS-74](ISSUE_DETAILS.md#gs-74) | Desktop: starting a shelfmark fetch while one runs blocks the window until the running request ends | `genizah_app.py::start_metadata_loading`, `shared/metadata_manager.py::batch_fetch_shelfmarks` | 2026-10-04 | ❌ Open |
| [GS-75](ISSUE_DETAILS.md#gs-75) | Fragment Puzzle follow-ups after the 2026-09-27 work-loss fix | `desktop/puzzle.py`, `desktop/corrections_ui.py`, `web/pages/puzzle.py` | 2026-09-27 | ❌ Open |
| [GS-76](ISSUE_DETAILS.md#gs-76) | Desktop threads: browse PGP/enrich/volume workers replaced while running, worker-capturing finished lambdas, Compare/card image races, Lab close leaves search/enrich running, unbounded quit | `genizah_app.py` (`enrich_browse_worker`, `_browse_pgp_worker`, `_volume_manifest_worker`, `closeEvent`); `desktop/join_workbench.py`; `desktop/viewers.py::stop_threads`; `desktop/browse_prefetch.py`, `desktop/catalog_search.py`, `desktop/empty_search_offers.py` | 2026-09-27 | ❌ Partly fixed |
| [GS-77](ISSUE_DETAILS.md#gs-77) | `is_logged_in()` is a network request on the UI thread | `desktop/supabase_corrections_client.py::is_logged_in`; `genizah_app.py::_update_corner_login_state` | 2026-09-27 | ❌ Open |
| [GS-80](ISSUE_DETAILS.md#gs-80) | The "already in sync" check at log-in ignores whose cloud ids the lists hold | `genizah_app.py::_on_lists_preview` | 2026-09-27 | ❌ Open |
| [GS-81](ISSUE_DETAILS.md#gs-81) | "Notes that differ" also counts entries whose tags differ | `genizah_app.py::_sync_note_lines`, `shared/lists_sync.py::count_differing_notes` | 2026-09-27 | ❌ Open |
| [GS-82](ISSUE_DETAILS.md#gs-82) | The desktop note field is one line, so a note holding both versions shows as one | `genizah_app.py` (`lists_detail_note`, a `QLineEdit`) | 2026-09-27 | ❌ Open |
| [GS-83](ISSUE_DETAILS.md#gs-83) | `joins_cache.pkl` and `lab/lab_config.json` are written in place | `shared/joins_manager.py`, `shared/lab_settings.py` | 2026-09-25 | ❌ Open |
| [GS-85](ISSUE_DETAILS.md#gs-85) | Search-tab `excluded_shelfmarks` are never applied | `genizah_app.py` (Search Exclude Manuscripts) | 2026-09-25 | ❌ Open |
| [GS-86](ISSUE_DETAILS.md#gs-86) | New pressed during the startup restore is undone by the restore | `genizah_app.py::_restore_session` (`processEvents` calls) | 2026-09-25 | ❌ Open |
| [GS-88](ISSUE_DETAILS.md#gs-88) | Update download: Cancel can wait up to 600 s, closing leaves the download running, and a cancel is reported as a failure | `desktop/gui_threads.py::UpdateDownloaderThread`; `desktop/update_ui.py` (closeEvent, execute_update) | 2026-09-25 | ❌ Open |

### Website

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-365](ISSUE_DETAILS.md#gs-365) | Three small images ask by page without the volume | `web/components/candidate_grid.py` (the Joins Lab's candidates), `web/pages/browse.py` (the joined fragments' small image), `shared/export_dossier.py` (the dossier's image links) | 2026-12-30 | ❌ Open |
| [GS-366](ISSUE_DETAILS.md#gs-366) | A small image that the library did not answer for stays away until the page is loaded again | `web/pages/browse_desk_images.py::_image_html`, `web/pages/search_results.py` (the result cards' image) | 2026-12-30 | ❌ Open |
| [GS-368](ISSUE_DETAILS.md#gs-368) | Of two joined manuscripts with the same number at two libraries, one is shown | `web/components/joins_panel.py::_fetch_connected_fragments_uncached`, `view_all_entries` | 2026-12-30 | ❌ Open |
| [GS-357](ISSUE_DETAILS.md#gs-357) | The Puzzle's right-click menu is in English on the Hebrew website | `web/pages/puzzle.py::_showContextMenu` | 2026-12-27 | ❌ Open |
| [GS-347](ISSUE_DETAILS.md#gs-347) | Browse by Identification takes seconds of the server for each opening, and visitors queue | `web/pages/catalog_browse.py::create_catalog_browse_page` (`refresh_results`, `_resolve_all`) | 2026-12-23 | ❌ Open |
| [GS-332](ISSUE_DETAILS.md#gs-332) | On the website, shared/ modules log to a logger with no handler, so their info lines are lost (the desktop half is fixed) | `shared/*.py` (`logging.getLogger(__name__)`); the web app's logging setup (`web/main.py`) | 2026-12-07 | ❌ Open |
| [GS-328](ISSUE_DETAILS.md#gs-328) | A Princeton Geniza Project translation's credit does not name the project in words | `shared/transcription_credits.py::resolve_transcription_credit` (the `KIND_TRANSLATION` branch) | 2026-12-05 | ❌ Open |
| [GS-297](ISSUE_DETAILS.md#gs-297) | Fragment Puzzle forgets that a mirrored fragment stands in for a missing side | `web/pages/puzzle.py` (`flipAllPuzzle`, `_standIn`, `getState`), `shared/puzzle_model.py::PuzzleFragment` | 2026-11-18 | ❌ Open |
| [GS-298](ISSUE_DETAILS.md#gs-298) | Fragment Puzzle shows transparency faults around fragments | `web/pages/puzzle.py` (canvas, background removal), `shared/puzzle_image_service.py`, `shared/puzzle_export.py::compose_puzzle_export` | 2026-11-18 | ❌ Open |
| [GS-299](ISSUE_DETAILS.md#gs-299) | Zooming in is slow in the Fragment Puzzle | `web/pages/puzzle.py` (canvas zoom) | 2026-11-18 | ❌ Open |
| [GS-301](ISSUE_DETAILS.md#gs-301) | "Search all transcriptions" reruns with the current "Search only in..." filters | `web/pages/search.py::_search_all_sources`, `execute_search` | 2026-11-18 | ❌ Open |
| [GS-293](ISSUE_DETAILS.md#gs-293) | The Toggle Filters panel drops the other result filters | `web/pages/search.py::apply_filters`, `clear_filters` | 2026-11-16 | ❌ Partly fixed |
| [GS-292](ISSUE_DETAILS.md#gs-292) | An NLI image served by the Cambridge route keeps the Cambridge credit | `web/api.py::_cambridge_image`, `web/pages/browse.py` (image credit footer), `web/pages/search_results.py::open_advanced_dialog` | 2026-11-11 | ❌ Open |
| [GS-278](ISSUE_DETAILS.md#gs-278) | Search-hit highlighting in the reading view does not match through vowel points | `web/pages/browse.py::highlight_text` | 2026-10-27 | ❌ Open |
| [GS-273](ISSUE_DETAILS.md#gs-273) | Reading desk: the saved version choice is keyed by list position (src_<i>), so it opens a different source when the fragment's PGP/FGP list changes | `web/pages/browse.py` (reading-desk version options, `state.reading_desk_selected_sources`) | 2026-10-26 | ❌ Partly fixed |
| [GS-91](ISSUE_DETAILS.md#gs-91) | Website: Back to a search-within or visual-similarity search whose run is no longer kept runs it over the whole corpus | `web/pages/search.py::_search_url`, page start `elif initial_query`; `web/search_runs.py` | 2026-10-22 | ❌ Open |
| [GS-92](ISSUE_DETAILS.md#gs-92) | Website: a search still preparing can be evicted from the run registry before finished ones | `web/search_runs.py` (`_prune`, `_oldest_first_removable`) | 2026-10-22 | ❌ Open |
| [GS-93](ISSUE_DETAILS.md#gs-93) | Website: Back to a search shows its rows without the Filter Results panel's constraints | `web/pages/search.py` (Filter Results inputs); `web/pages/search_state.py::_post_filters` | 2026-10-22 | ❌ Open |
| [GS-94](ISSUE_DETAILS.md#gs-94) | Supabase calls still on the event loop: /corrections save/approve/reject, add-all list create, comment picker, edit-mode read | `web/pages/corrections.py:554/822/837`; `web/pages/search.py:3787` (`create_list_sync`); `web/components/comment_dialog.py:112/157`; `web/pages/browse.py:2762` (the /lists page and the Add from List dialogs are off it since 2026-12-05) | 2026-10-21 | ❌ Open |
| [GS-95](ISSUE_DETAILS.md#gs-95) | Responsa downgrade warnings follow the server process's language, not the visitor's | `shared/search_engine.py::_tr`; `web/translations.py::tr_engine_message`; `web/pages/search.py:3130` | 2026-10-20 | ❌ Partly fixed |
| [GS-96](ISSUE_DETAILS.md#gs-96) | A 404 under the running `/_nicegui/<version>/` prefix is sent `Cache-Control: public, max-age=31536000, immutable` | NiceGUI's `SetCacheControlMiddleware` | 2026-10-20 | ❌ Open |
| [GS-97](ISSUE_DETAILS.md#gs-97) | Hebrew pages shift after first paint (CLS p50 ~0.84 on / and /search): body.hebrew-mode and Quasar's RTL layout are set only by script once Quasar has loaded | `web/main.py::apply_theme_immediately` | 2026-10-20 | ❌ Partly fixed |
| [GS-98](ISSUE_DETAILS.md#gs-98) | Web Fragment Puzzle: two tabs on one draft -- the last auto-save wins | `web/pages/puzzle.py::_auto_save_now` | 2026-10-20 | ❌ Open |
| [GS-99](ISSUE_DETAILS.md#gs-99) | Dead lookup: `state.meta_mgr._shelf_to_sys` in the web Puzzle's join loader | `web/pages/puzzle.py` (fragments fallback in the joins loader) | 2026-10-18 | ❌ Open |
| [GS-100](ISSUE_DETAILS.md#gs-100) | Visual Similarity window: each look-alike keeps only its first domain | `web/components/visual_similarity_dialog.py::show_visual_similarity_dialog` (`_enrich`) | 2026-10-18 | ❌ Open |
| [GS-101](ISSUE_DETAILS.md#gs-101) | Website full-text highlighting compiles the pattern on the event loop under a 0.25 s budget a Maximum-size pattern cannot meet | `web/pages/search_results.py::highlight_full_text_html/_render_full_text`, `search_regex.py::compile` | 2026-10-12 | ❌ Open |
| [GS-102](ISSUE_DETAILS.md#gs-102) | Website: Num Changes shows the saved mode's value after a link to another mode | `web/pages/search.py` (Num Changes initial value, `resolve_search_bootstrap`) | 2026-10-07 | ❌ Open |
| [GS-103](ISSUE_DETAILS.md#gs-103) | Website: a completed search-within step is saved without re-checking that its chain is still the page's | `web/pages/search.py::_complete_chain`, _enter_refine_mode | 2026-10-07 | ❌ Open |
| [GS-104](ISSUE_DETAILS.md#gs-104) | Web small gaps: 700px Sefaria dialog, sidebar saved closed ((a) 0-result 'Ready to search' and stale zero-result flag fixed 2026-12-05) | `web/pages/parallels.py:4141`; `web/main.py::toggle_drawer` | 2026-10-06 | ❌ Partly fixed |
| [GS-105](ISSUE_DETAILS.md#gs-105) | Web accessibility: icon-only buttons without a name, and an Atlas without keyboard access | `web/` (icon buttons), `web/static/js/atlas_decode.js` | 2026-10-06 | ❌ Open |
| [GS-107](ISSUE_DETAILS.md#gs-107) | Puzzle: Manchester fragments often show without background removal | `web/api.py::manchester_image`, `_fetch_provider_image`, `puzzle_ext_image`; `shared/upstream_fetch.py::IMAGE_TIMEOUT` | 2026-09-29 | ❌ Open |
| [GS-108](ISSUE_DETAILS.md#gs-108) | Web lists: get_list_items is still unpaged (Joins Lab and Puzzle pickers, list Excel export, comment/joins/discoveries pickers), and Add page to list puts 'Page N' in the shelfmark instead of sending page | `web/supabase_client.py::get_list_items`, `add_list_item`; `web/user_lists.py`; `web/pages/joins_lab.py`, `web/pages/puzzle.py`; `web/pages/browse.py` (Add page to list) | 2026-09-27 | ❌ Partly fixed |
| [GS-109](ISSUE_DETAILS.md#gs-109) | Copy may be refused on Safari/iOS: the clipboard write runs after a server round trip, outside the click's user activation | `web/clipboard.py::copy_text_to_clipboard` and its callers | 2026-09-25 | ⏳ Needs a check |
| [GS-110](ISSUE_DETAILS.md#gs-110) | Bulk "Copy Selected Text" fetches each result's full text synchronously on the event loop | `web/pages/search.py::bulk_copy_text` (`state.searcher.get_full_text_by_id`) | 2026-09-25 | ❌ Open |

### API and AI

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-287](ISSUE_DETAILS.md#gs-287) | A broad Title/Shelfmark search from a background API job gets the worker's full time limit after the server already resolved its manuscripts | `web/research_jobs.py::IsolatedEngine.__getattr__` (the `_TO_WORKER` branch after `_metadata_search`) | 2026-11-03 | ❌ Open |
| [GS-112](ISSUE_DETAILS.md#gs-112) | Per-IP limits: IPv6 keying follow-up | `web/api_hardening.py::_resolve_rate_limit_key`, the puzzle limiter in `web/api.py` | 2026-10-07 | ❌ Open |

### Discovery

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-113](ISSUE_DETAILS.md#gs-113) | A span lying wholly inside a work's preamble is addressed as unit 0 with zero or negative overlap | `shared/discovery_locus.py::units_for_span`, `::_floor_index` | 2026-08-12 | ❌ Open |
| [GS-114](ISSUE_DETAILS.md#gs-114) | Judeo-Arabic locus labels run to 100 characters; the only safe fix (work-uniform colon-trim) is not built | locus_unit.label_he (live artifact); `shared/discovery_locus.py`, and the sidecar build script (kept in the private repository) | 2026-08-10 | ❌ Open |
| [GS-115](ISSUE_DETAILS.md#gs-115) | Multi-span rows (7.0% of addressable rows) are baked with one window, so citations can be incomplete (card 76); WP4 still deferred | `project_ref_span` in the sidecar build script (kept in the private repository); `shared/discovery_locus.py` | 2026-08-10 | ❌ Open |
| [GS-116](ISSUE_DETAILS.md#gs-116) | Judeo-Arabic supplement headings show visually-ordered (reversed) shelfmark sigla as addresses; owner decision pending | locus_unit.label_he for w000071 units 367-370 (live artifact) | 2026-08-10 | ❌ Open |
| [GS-117](ISSUE_DETAILS.md#gs-117) | Public projection re-materializes identifications from public rows only, so pruning a tie competitor can promote rows into the main pool | `_materialize_public_identification` in the public-projection build script (kept in the private repository) | 2026-08-10 | ❌ Open |
| [GS-118](ISSUE_DETAILS.md#gs-118) | The canonical-text mask file predates the corpus it covers, so 247+ Sefaria (REF2:sef_*) works have no masking | `same_work_spike/probe/data/ref_canon_masks_v2.json`; `scripts/discovery_v4_extend_masks.py` | 2026-08-09 | ❌ Open |
| [GS-119](ISSUE_DETAILS.md#gs-119) | 725 'confirms' identifications rest on a per-work attestation about OTHER manuscripts, attached even when this one is not a witness | the novelty-probe and work-witness build scripts, kept in the private repository | 2026-08-09 | ❌ Open |
| [GS-120](ISSUE_DETAILS.md#gs-120) | Help methods page: a graded band never shows its sample draw size, because help.py reads draw_size and band_precision has no such column | `web/pages/help.py::_measured_sample_parts`; the `band_precision` DDL (`docs/specs/discovery-sidecar-schema-v1.md`) | 2026-08-09 | ❌ Partly fixed |
| [GS-121](ISSUE_DETAILS.md#gs-121) | Two JA works (w001151, w000065) still carry Latin-script author strings in the public sidecar and split the author facet | works.author in the public artifact; `OWNER_AUTHOR_RULINGS` in the author-authority build script, kept in the private repository | 2026-08-04 | ❌ Open |
| [GS-122](ISSUE_DETAILS.md#gs-122) | w000160: title/author collision in the review data | `discovery-v5-REVIEW.db` review_row (w000160); the work-domains curation script, kept in the private repository | 2026-08-03 | ❌ Open |
| [GS-123](ISSUE_DETAILS.md#gs-123) | w000154: corpus membership unresolved in the review data | `discovery-v5-REVIEW.db` review_row (w000154); the work-domains curation script, kept in the private repository | 2026-08-03 | ❌ Open |

### Accounts and community

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-355](ISSUE_DETAILS.md#gs-355) | On the website, Mine leaves out the reader's own items once 500 newer ones have been added | `web/pages/community.py::_Front`, `web/community_feed.py::read` | 2026-12-25 | ❌ Open |
| [GS-342](ISSUE_DETAILS.md#gs-342) | In a manuscript whose pages repeat a number and are not in the volume map, the pages' corrections cannot be told apart | `genizah_app.py::GenizahGUI._browse_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_refresh_versions` | 2026-12-22 | ❌ Open |
| [GS-343](ISSUE_DETAILS.md#gs-343) | Submit after saving a draft sends the draft as saved, not the text typed since | `genizah_app.py::GenizahGUI._browse_save_correction`, `desktop/result_dialog.py::ResultDialog._rd_save_correction` | 2026-12-22 | ❌ Open |
| [GS-336](ISSUE_DETAILS.md#gs-336) | List sync scenario seed 17173 loses a removal: the entry stays in the cloud list after a settle | `shared/lists_sync.py`; `tests/list_sync_scenarios.py` (invariant 11, removal-lost) | 2026-12-10 | ❌ Open |
| [GS-125](ISSUE_DETAILS.md#gs-125) | Hardening: narrow `profiles` column grants | `supabase_setup.sql` (profiles SELECT grants); every profiles select('*') | 2026-10-21 | ❌ Open |
| [GS-126](ISSUE_DETAILS.md#gs-126) | Closing while an upload request is unanswered can bring a removed or moved entry back later | `desktop/lists_sync_runner.py::shutdown`, `shared/lists_manager.py::abandon_upload` | 2026-09-27 | ❌ Open |
| [GS-127](ISSUE_DETAILS.md#gs-127) | An entry removed at the moment the upload sends it is still inserted or moved | `shared/lists_manager.py` (`withdrawn_now`, `finish_upload`) | 2026-09-27 | ❌ Open |
| [GS-128](ISSUE_DETAILS.md#gs-128) | A killed process loses what the running upload established | `shared/lists_manager.py` (`begin_upload` to `finish_upload`) | 2026-09-27 | ❌ Open |
| [GS-129](ISSUE_DETAILS.md#gs-129) | An account switch drops the other account's pending moves | `shared/lists_sync.py::apply_account_guard` | 2026-09-27 | ❌ Open |
| [GS-130](ISSUE_DETAILS.md#gs-130) | While lists.pkl cannot be saved, a removal can reach the website but not the file | `shared/lists_manager.py::save`, `desktop/lists_sync_runner.py` | 2026-09-27 | ❌ Open |
| [GS-131](ISSUE_DETAILS.md#gs-131) | One hung request holds the list-sync queue for up to 120 s | `desktop/lists_sync_runner.py` | 2026-09-27 | ❌ Open |
| [GS-132](ISSUE_DETAILS.md#gs-132) | After Logout the account stays logged in for up to 10.5 s | `genizah_app.py::_do_logout` (`LOGOUT_SYNC_BUDGET_S`) | 2026-09-27 | ❌ Open |
| [GS-133](ISSUE_DETAILS.md#gs-133) | A moved entry's old row that the website edited waits for a Download or Merge | `shared/lists_sync.py::_settle_moved_row` | 2026-09-27 | ❌ Open |
| [GS-134](ISSUE_DETAILS.md#gs-134) | A move into a list in the Trash waits until Restore | `shared/lists_sync.py::_settle_moved_row` (`deferred`) | 2026-09-27 | ❌ Open |
| [GS-135](ISSUE_DETAILS.md#gs-135) | A list deleted for good here stays on the website, empty | `shared/lists_sync.py` (list-level sync) | 2026-09-27 | ❌ Open |
| [GS-136](ISSUE_DETAILS.md#gs-136) | A Download can put back an entry waiting for its delete one sync early | `shared/lists_sync.py::_suppressed` | 2026-09-27 | ❌ Open |
| [GS-137](ISSUE_DETAILS.md#gs-137) | Putting an entry back while its removal is being sent still deletes the website copy | `shared/lists_manager.py::_restore_cloud_row` | 2026-09-27 | ❌ Open |
| [GS-138](ISSUE_DETAILS.md#gs-138) | A list Move made on another computer becomes a copy: this computer's next upload re-inserts the entry in the old list | `shared/lists_sync.py` | 2026-09-27 | ❌ Open |
| [GS-139](ISSUE_DETAILS.md#gs-139) | Duplicate list names stay duplicated on the website | `shared/lists_manager.py::merge_duplicate_group`, `shared/lists_sync.py::_map_lists` | 2026-09-27 | ❌ Open |
| [GS-140](ISSUE_DETAILS.md#gs-140) | Rows the desktop never records come back, marked, after their text is deleted here | `shared/lists_sync.py::_reconcile` | 2026-09-27 | ❌ Open |
| [GS-146](ISSUE_DETAILS.md#gs-146) | Web /corrections shows the raw English scope badge | `web/pages/corrections.py` (comment card badge) | 2026-09-25 | ❌ Open |
| [GS-147](ISSUE_DETAILS.md#gs-147) | get_user_client() silently returns the anonymous client when a token refresh fails, so user-scoped reads can look empty | `web/supabase_client.py::get_user_client` (lines 466-475), empty_trash | 2026-09-25 | ❌ Open |
| [GS-148](ISSUE_DETAILS.md#gs-148) | Star icons show as outline for everyone, signed-in users included | `web/user_lists.py:752-765`; `web/components/add_to_list_dialog.py::get_star_icon` | 2026-09-25 | ❌ Open |
| [GS-149](ISSUE_DETAILS.md#gs-149) | Un-hiding an identification reports success when RLS changed 0 rows | `web/discovery_suppression.py::unsuppress` | 2026-09-25 | ❌ Open |
| [GS-150](ISSUE_DETAILS.md#gs-150) | Hardening: desktop sign-in token storage | `desktop/supabase_corrections_client.py` | — | ❌ Open |

### Data and sidecars

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-369](ISSUE_DETAILS.md#gs-369) | Records without images that may be a manuscript with images are not decided | `scripts/build_same_manuscript.py` | 2026-12-31 | ❌ Open |
| [GS-359](ISSUE_DETAILS.md#gs-359) | The measurements of some 390 Manchester records are shown at twice or half their size | `shared/manuscript_info.py`, `shared/catalog_criteria.py` (the measured ranges), `manuscript_measurements` | 2026-12-28 | ❌ Open |
| [GS-329](ISSUE_DETAILS.md#gs-329) | The browse map is a pickle, read by unpickling | `shared/indexer.py::Indexer._build` (writes `browse_map.pkl`), `shared/search_engine.py` and `shared/editions_indexer.py` (read it) | 2026-12-06 | ❌ Open |
| [GS-330](ISSUE_DETAILS.md#gs-330) | The alias index's built-in collision safety net is empty | `shared/shelfmark_bridge.py::_BUILTIN_COLLISION_KEYS`, `load_collision_keys` | 2026-12-06 | ❌ Open |
| [GS-325](ISSUE_DETAILS.md#gs-325) | Many scholarly texts cannot be placed on a page because their canvases do not number the fragment's images | `shared/editions_indexer.py::_canvas_numbers`, `fgp_documents` (whole-document rows' `page_num`) | 2026-11-30 | ❌ Open |
| [GS-316](ISSUE_DETAILS.md#gs-316) | The catalogue detail never reads the sizes: their table has no record ids | `shared/fjms_service.py::FjmsService.get_catalog_detail` | 2026-11-27 | ❌ Open |
| [GS-302](ISSUE_DETAILS.md#gs-302) | Vernadsky and Budapest seminary records carry another library's code in libraries.csv | `libraries.csv` column 3 (`library_code`) | 2026-11-19 | ❌ Open |
| [GS-303](ISSUE_DETAILS.md#gs-303) | 14 records in libraries.csv have no library code and no shelfmark | `libraries.csv` columns 2-3 | 2026-11-19 | ❌ Open |
| [GS-288](ISSUE_DETAILS.md#gs-288) | The Blau gate does not check form-level cross-reference targets | `scripts/verify_blau_sidecar.py` (the cross-reference checks); `scripts/build_blau_sidecar.py` (`forms.target_ids`) | 2026-11-03 | ❌ Open |
| [GS-279](ISSUE_DETAILS.md#gs-279) | Our copy of CUDL's item list lacks items CUDL publishes, so their records get no Cambridge link | `cambridge_genizah.json` -> `nli_data/nli_crossref.db` (`cambridge_manifests`, built by `scripts/import_nli_crossref.py`) | 2026-10-29 | ❌ Open |
| [GS-151](ISSUE_DETAILS.md#gs-151) | A failed NLI metadata fetch is cached as "Unknown" (and saved, on the desktop) | `shared/metadata_manager.py::fetch_nli_data`, `batch_fetch_shelfmarks` (+ `save_caches`) | 2026-09-25 | ❌ Open |
| [GS-152](ISSUE_DETAILS.md#gs-152) | PGP import can still produce a sidecar that is wrong but passes every check | `scripts/import_pgp_full.py`, `import_pgp_sections.py`, `pgp_transcriptions_export.py` | 2026-09-22 | ❌ Open |
| [GS-153](ISSUE_DETAILS.md#gs-153) | Four sibling translate scripts accept a blank API answer as a successful translation | `scripts/translate_*.py` (four) translate_with_retry, lines `101/164/146/127` | 2026-09-21 | ❌ Open |
| [GS-154](ISSUE_DETAILS.md#gs-154) | Oxford licence attribution is incomplete: no Schaaf number, no photographer credit, no per-object link | `web/services.py::ATTRIBUTION_BY_LIBRARY`; `shared/metadata_manager.py::OXFORD_IMAGE_CREDIT_EN`; `oxford_full_db.json` | 2026-09-02 | ❌ Open |

### Build, CI and tests

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-308](ISSUE_DETAILS.md#gs-308) | The scholarly-filter panel test fails now and then on a busy machine | `tests/test_scholarly_transcription_filter.py::test_the_filters_panel_keeps_the_scholarly_filter` (`_count_line_after`, 15 s) | 2026-11-22 | ❌ Open |
| [GS-290](ISSUE_DETAILS.md#gs-290) | The FGP gate-4 release-check test fails on one slow timing sample | `tests/test_fgp_gate4_chooser_validation.py::test_release_check_requires_the_file_gate_4_validated`, `scripts/fgp_gate4_chooser_validation.py` (C6 latency, the `latency.ratio_vs_today` budget) | 2026-11-05 | ❌ Open |
| [GS-281](ISSUE_DETAILS.md#gs-281) | Collecting the Joins Lab compare-details Qt test makes the Responsa refusal tests fail | the Joins Lab's old compare-details test (the polluter, since replaced by `tests/test_desktop_joins_compare.py`); `tests/test_responsa_api_refusal.py`, `tests/test_responsa_refusal_surfaces.py`, `tests/test_responsa_star_crossings.py` (the victims) | 2026-10-30 | ❌ Open |
| [GS-282](ISSUE_DETAILS.md#gs-282) | The Fragment Puzzle close tests and the update-check thread tests fail when run with other desktop tests | `tests/test_puzzle_canvas_integrity.py`, `tests/test_update_check_thread_lifetime_qt.py` (victims; polluter not found yet) | 2026-10-30 | ❌ Open |
| [GS-271](ISSUE_DETAILS.md#gs-271) | The tracker scripts' atomic write does not keep a POSIX file's group | `scripts/open_issues_model.py::write_text` | 2026-10-25 | ❌ Open |

### Documentation

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-156](ISSUE_DETAILS.md#gs-156) | `NICEGUI_RELOAD` defaults to `true` in code but is documented as `false` | `web/main.py:4076-4077`; the private deployment guide; `docs/guides/ENV_VARS.md` | 2026-09-25 | ❌ Open |

### Server and operations

| ID | Issue | Where | Opened | Status |
|----|-------|-------|--------|--------|
| [GS-158](ISSUE_DETAILS.md#gs-158) | `scripts/cleanup_duplicate_lists.py` would lose entries | `scripts/cleanup_duplicate_lists.py` (kept in the private repository) | 2026-09-27 | ❌ Open |
