# scripts/

Tooling for the project's owner and its sessions: build and deploy helpers, test and CI runners, measurements,
one-off audits and repairs, and importers. The directory is one flat namespace (`scripts.<name>`) with no
index until now, so this file groups the files by purpose, one line each, taken from the file's own header.

Entry points CLAUDE.md tells a session to use: `init.py` / `init.ps1` (session start), `run_local_tests.py`
(tests), `check_docs.py` (before finishing), `bump_version.py` (releases), `collect_changelog.py` and
`collect_open_issues.py` (fragments), `archive_closed_issues.py` (closing issues).

"(not referenced)" marks a file whose name, with its extension, appears in no other file of the repository
outside this one. Such a file may still be imported by module name or run by hand; the mark is a lead for
a clean-up decision, not a verdict. Nothing is moved or deleted on that account.

## Session and gates

Several of these are named in CLAUDE.md as what a session should run.

- `init.py` -- session-start orientation (repo state, tracker, alerts, gates) for any platform; `--no-gates`
  skips the slow parts
- `init.ps1` -- the PowerShell twin of init.py; change both together
- `check_docs.py` -- documentation health check: critical docs, outdated terms, links, size ceilings,
  contract-header dates
- `check_security_alerts.py` -- shows GitHub's open security alerts and fails while one needs a decision
- `check_worktree_links.ps1` -- names every junction or symlink inside a git worktree before a forced
  removal
- `check_sys_id_prefixes.py` -- re-measures which sys_id prefixes the corpus contains; fails if one is
  outside the `99` namespace
- `private_repo.py` -- where the private repository's files are, for the scripts that read or write them
- `server.py` -- command-line manager for the local web server (start, stop, restart, status; interactive
  menu)
- `gen_code_index_section.py` -- writes a CODE_INDEX.md-style section for a Python module from its top-level
  functions and classes

## Release and version

- `bump_version.py` -- updates the version in every file that carries it (`version.py`, installer metadata,
  README header)
- `checkpoint_sidecars.py` -- folds each SQLite sidecar's WAL journal into its .db file before the installer
  is built
- `check_shipping_sidecar.py` -- refuses to build an installer around a `pgp.db` that holds withheld
  translations

## Changelog and tracker

- `collect_changelog.py` -- folds the `changelog.d/` fragments into CHANGELOG.md (a release step)
- `collect_open_issues.py` -- folds the `docs/open_issues.d/` fragments into the tracker and the issue
  details, and gives them IDs
- `archive_closed_issues.py` -- moves closed rows out of the tracker and backlog into the archive and
  regenerates the counts
- `open_issues_model.py` -- the shape of the tracker, backlog and issue-details files (parsing and
  rendering)
- `split_open_issues.ps1` -- one-time split of the tracker into a small tracker and an archive; must not be
  re-run

## Tests and CI

- `run_local_tests.py` -- runs the test suite in balanced, disposable, parallel chunks (use instead of one
  big pytest run)
- `run_gui_tests.py` -- runs the gui-marked tests one file per process, because Qt state leaks between tests
- `fold_lane_timings.py` -- folds CI's measured test timings into `tests/lane_durations.json`
- `lane_plugin/genizah_lane_rmtree.py` -- the one folder-removal function of the test runner and its plugin
  (handles Windows leftovers)
- `lane_plugin/genizah_lane_tmp_retention.py` -- pytest plugin for the runner: removes a test's tmp_path
  once it has passed (not referenced)
- `wait_for_http.py` -- polls an HTTP origin until it answers, or exits non-zero with a reason (used by a CI
  job) (not referenced)
- `ci_materialize_discovery_fixture.py` -- builds a loader-ready synthetic discovery sidecar so CI can
  exercise the findings page
- `generate_pdf_render_fixtures.py` -- generates the PDF fixtures for the page-renderer tests
- `generate_single_word_fixture.py` -- generates the PDF fixtures for the detect-then-fallback tests
- `build_cudl_fixture.py` -- generates `tests/fixtures/cudl_must_resolve.csv` from real catalogue data,
  validating each row
- `build_cudl_baseline_resolved.py` -- records which Cambridge classmarks resolved before the CUDL bridge
  migration, as a test baseline (not referenced)
- `build_shelfmark_resolve_baseline.py` -- records today's shelfmark resolver answers as a baseline fixture
  for a later comparison
- `diff_shelfmark_resolve_baseline.py` -- reviews a regenerated shelfmark baseline against the previous one,
  entry by entry
- `e2e_puzzle_autosave.py` -- real-browser check of the web Fragment Puzzle's saving (auto-save, restore,
  crop)
- `e2e_puzzle_autosave_app.py` -- runs the web app with offline test seams for the puzzle browser check
- `search_output_snapshot.py` -- snapshots search output on a small fixture index, to prove a change leaves
  results identical (not referenced)
- `schedule_nightly_search_gate.ps1` -- registers the nightly real-index check of search combinations as a
  Windows scheduled task
- `verify_search_combinations.py` -- real-index check that combined searches do not miss what the
  50,000-candidate cut-off left out
- `test_bg_removal_samples.py` -- tries background removal on about 30 real fragment images and writes an
  HTML report (not referenced)
- `test_nli_fetch.py` -- no description in the file (code: fetches external IIIF data for one example link)
  (not referenced)
- `verify_export.py` -- no description in the file (code: exports mock results from the desktop app
  headless)
- `verify_newline_removal.py` -- no description in the file (code: checks by regex that a newline-removal
  change is in `genizah_app.py`) (not referenced)

## Building indexes and sidecars

The read-only data the apps serve. Each builder is paired with a verifier, listed under Deploy.

- `build_editions_index.py` -- builds a generation of the editions index from the FGP and PGP sidecars
- `build_passage_index.py` -- builds the passage index where the web app reads it; safe to run on the server
- `build_atlas_asset.py` -- offline bake of the Visual Atlas preview data (clusters of related manuscripts)
- `build_shelfmark_tree.py` -- builds the shelf-tree sidecar: every manuscript on its library's shelf
- `build_catalog_text_sidecar.py` -- builds the catalogue text search sidecar from the FJMS sidecar and
  related inputs
- `build_ie_volume_map.py` -- builds the map from multi-volume manuscripts to their IIIF manifest suffixes
  from NLI MARC records
- `build_work_registry.py` -- attaches the known-work registry to the review database (dedup plan, step 1)
- `build_residue_patterns_artifact.py` -- builds the adjudication artifact for classmarks the synthetic-row
  pass left unresolved
- `rebuild_browse_map.py` -- rebuilds `browse_map.pkl` from the corpus files without a full re-index
- `rebuild_index.sh` -- rebuilds the main index from the repaired corpus; deliberately does not restart the
  web service
- `index_transcriptions_offsets.py` -- indexes each page's character span inside the one large
  transcriptions file (not referenced)
- `attach_formula_flags.py` -- attaches `formula_fact`, the liturgy and formulary detector, to the review
  database
- `attach_htr_realignment.py` -- gives rows that use a human transcription an address in the HTR file, by
  alignment
- `work_units.py` -- per-work unit tables (citable divisions as offsets) and the builders that need no
  source format
- `export_fist_enrichment.py` -- exports FIST enrichment data to the `fjms_enrichment.db` sidecar
- `import_measurements.py` -- adds the FIST measurement tables to `fjms_enrichment.db` (second step after
  the export)
- `migrate_fjms_criteria.py` -- upgrades an FJMS sidecar from 5.0.x to 5.1.0 with the catalogue criteria
  data
- `fjms_book_names.py` -- finds the name of the book a FIST catalogue record was taken from
- `import_nli_crossref.py` -- imports the NLI crossreference and Cambridge IIIF data into `nli_crossref.db`
- `import_visual_similarity.py` -- imports visual-similarity pairs from FIST.db into the
  `visual_similarity.db` sidecar
- `export_pgp_sidecar.py` -- exports the PGP reference data from Supabase into `pgp_data/pgp.db`
- `generate_unified_variants.py` -- builds the unified list of letter variants (1-1 and 2-1), sorted by
  frequency, for the variants slider
- `multichar_pairs.py` -- generated table of multi-character letter-pair definitions from a V0.7 versus V0.8
  comparison
- `generate_multichar_pairs.py` -- turns the letter-merge report spreadsheet into ready-made, sorted Python
  lists (Hebrew description) (not referenced)
- `apply_v08_repair.py` -- applies or verifies the cross-manuscript repair of the V0.8 corpus file
- `build_v08_repair_manifest.py` -- derives the V0.8 repair manifest from the corpus itself
- `phase86_apply.py` -- runs the CUDL-coverage synthetic-row regeneration sequence from one cross-platform
  entry point
- `phase86_inject_synthetic_to_main_db.py` -- injects synthetic catalogue ids into an existing
  `fjms_enrichment.db` without a full export

### Dictionaries (Blau, Lane, Friedman)

- `build_blau_sidecar.py` -- builds `blau_data/blau.db`, the Judeo-Arabic dictionary sidecar, from the
  digital edition's JSON
- `build_arabic_sidecar.py` -- builds `arabic_data/arabic.db`, the Arabic dictionary sidecar (Lane), with a
  frequency count
- `build_friedman_sidecar.py` -- builds `friedman_data/friedman.db` from the verified Friedman dictionary
  candidates
- `prepare_friedman_dictionary.py` -- archives and inspects the Friedman PDFs and builds an offline
  page-search candidate
- `friedman_units.py` -- recovers dictionary units from the archived Friedman PDFs, glyph by glyph
- `friedman_index.py` -- reads the rows of Friedman's index of forms from the recovered extraction
- `dictionary_search_indexes.py` -- reproducible expression rows from each dictionary's own text and listed
  verb stems (not referenced)
- `arabic_closed_class.json` -- closed-class word table (prepositions, particles, numerals) mapped to Lane
  articles

### FGP transcriptions pipeline

Gates 1 to 5 of the FGP source-folders plan; each `.expect.json` holds the counts a run must reproduce.

- `fgp_association_inventory.py` -- gate 1: ties every FGP source file to its FIST record, manuscripts and
  sidecar rows
- `fgp_association_inventory.expect.json` -- counts the gate 1 run must reproduce
- `run_fgp_association_inventory.ps1` -- runs gate 1 against its declared expectations (exit 0 = pass)
- `fgp_gate2_rules.py` -- gate 2: identity, credit, visibility and refresh rules
- `fgp_gate2_rules.expect.json` -- counts the gate 2 run must reproduce
- `run_fgp_gate2_rules.ps1` -- runs gate 2 against its declared expectations
- `fgp_gate3_text_pipeline.py` -- gate 3: the unified text pipeline, writing a separate output database
- `fgp_gate3_text_pipeline.expect.json` -- counts the gate 3 run must reproduce
- `fgp_gate3_approvals.json` -- approvals for held rows in gate 3, keyed on the row and both text hashes
- `run_fgp_gate3_text_pipeline.ps1` -- runs gate 3 twice and compares the two runs
- `fgp_gate4_chooser_validation.py` -- gate 4: the version chooser validated against the larger sidecar
- `fgp_gate4_chooser_validation.expect.json` -- counts the gate 4 run must reproduce
- `fgp_gate4_exclusions.json` -- rows gate 4 excludes because they are not transcriptions of a manuscript
- `run_fgp_gate4_chooser_validation.ps1` -- runs gate 4 twice and compares the two runs (not referenced)
- `fgp_gate5_positions.py` -- gate 5: the 20-image geometry check, then the word and line positions
  prototype
- `fgp_gate5_positions.expect.json` -- counts the gate 5 run must reproduce
- `run_fgp_gate5_positions.ps1` -- runs gate 5 twice and compares the two runs (not referenced)
- `fgp_docx_structure_census.py` -- census of Word features (tables, footnotes, hidden runs) that hold new
  rows out of the sidecar (not referenced)
- `fgp_nuscha_hidden_layer.py` -- keeps one team's hidden bookkeeping layer from its Word files in a store
  of its own (not referenced)
- `fgp_glyph_registry.py` -- glyph-name registry for re-reading FGP's PDF fonts (GS-276, step 1)
- `fgp_glyph_reread.py` -- re-reads FGP's PDF-text transcriptions through their fonts' glyph names (GS-276)
- `fgp_final_letters.py` -- infers the final letters the PDF font left as control characters, row by row,
  from a vocabulary
- `fgp_rebuild_text_and_credit.py` -- rebuilds FGP transcription text quality and fills the per-source
  credit
- `fgp_fill_credits_bilingual.py` -- fills the empty `source_credit` rows with bilingual credits, with a
  FIST fallback
- `check_fgp_sidecar.py` -- checks an FGP transcriptions sidecar before it is served (integrity, version,
  row count, checksum)
- `build_fgp_query_set.py` -- builds the FGP query set for the method comparison, with identifier-based
  ground truth (not referenced)

### Discovery (computed identifications)

- `discovery_ids.py` -- frozen id, validator and router primitives for the `discovery.db` sidecar
- `discovery_track1_contract.py` -- shared Track-1 release-contract schema, run identity and cohort registry
- `discovery_identification_eligibility.py` -- which reference material may originate an ordinary source
  identification (not referenced)
- `discovery_identification_eligibility.json` -- the reviewed eligibility entries for that rule, with their
  rulings
- `discovery_routing_cohorts.json` -- reviewed registry of reference-id namespaces and cohorts
- `discovery_v4_common.py` -- shared helpers for the V4 public-reference expansion (not referenced)
- `discovery_v4_catalog_audit.py` -- audits discovery works against pinned public catalogue snapshots (first
  V4 gate) (not referenced)
- `discovery_v4_extend_masks.py` -- computes canonical-text masks only for the references appended by V4
- `discovery_v4_verify_reference.py` -- independently verifies the V4 reference corpus and locus extension
  (not referenced)
- `discovery_v4_sources.json` -- curated source map for the V4 public-reference expansion
- `discovery_v4_1_sources.json` -- curated source map for the V4.1 candidate-only source expansion
- `discovery_v4_2_sources.json` -- curated source map for the V4.2 source expansion
- `discovery_v4_2_public_first_identities.json` -- ruled list of public-first identities for V4.2
- `emit_population_lock.py` -- measures the candidate population once against a named asset and freezes it
  as a JSON
- `verify_append_preservation.py` -- gate: a new discovery artifact may not silently lose live
  identifications
- `smoke_discovery_readiness.py` -- post-deploy readiness smoke for the discovery sidecar (seconds, not
  hours)
- `bench_discovery.py` -- benchmark of the discovery sidecar reads through the service
- `create_discovery_suppressed_table.sql` -- Supabase table for hiding single computed identifications from
  the live findings page (not referenced)
- `create_identification_reviews_beta.sql` -- Supabase table and functions for the community
  identification-review beta

## Deploy

Run by hand from a machine with server access. The verifiers are the gates run before a file is served.

- `deploy_arabic_sidecar.ps1` -- uploads the Arabic dictionary sidecar to the web server, checking it first
- `deploy_blau_sidecar.ps1` -- uploads the Blau dictionary sidecar to the web server, checking it first
- `deploy_catalog_text_sidecar.ps1` -- uploads the catalogue text search sidecar to the web server
- `deploy_editions_index.ps1` -- builds the editions index on the web server and puts it in place
- `deploy_fgp_sidecar.ps1` -- uploads the gate-4 FGP candidate to the web server as the FGP sidecar
- `deploy_friedman_sidecar.ps1` -- uploads the Friedman dictionary sidecar to the web server, checking it
  first
- `deploy_pgp_sidecar.ps1` -- uploads `pgp.db` to the web server, only if the shipping guard passes
- `deploy_shelfmark_tree_sidecar.ps1` -- uploads the shelf-tree sidecar to the web server
- `refresh_pgp_data.ps1` -- runs the PGP data refresh as one sequence that stops at the first failing step
- `refresh_cloudflare_realip.py` -- regenerates the nginx snippet that makes the real visitor address
  visible behind Cloudflare
- `genizah_cloudflare_realip.conf` -- the generated nginx snippet of Cloudflare edge ranges; rerun the
  refresh script, do not edit
- `verify_arabic_sidecar.py` -- gate for the Arabic sidecar: integrity, schema, counts, keys, credit
- `verify_blau_sidecar.py` -- gate for the Blau sidecar: integrity, schema, counts, lookup keys, credit
- `verify_catalog_text_sidecar.py` -- gate for the catalogue text sidecar before it is served or shipped
- `verify_friedman_sidecar.py` -- verifies a Friedman sidecar file on its own (the deploy gate)
- `verify_shelfmark_tree_sidecar.py` -- gate for the shelf-tree sidecar before it is served or shipped
- `verify_editions_index.py` -- gate for a generation of the editions index
- `verify_editions_search.py` -- gate for the editions search on the real indexes
- `verify_passage_index.py` -- release verifier for a passage index (offsets, reconstruction, fail-closed
  checks)
- `soak_search_api.py` -- live soak test against `/api/search`, observing the rate limit end to end; not
  part of CI
- `verify_privileged_column_guards.sql` -- checks the privileged-column-guards migration on a live Supabase
  project
- `verify_profiles_no_email_username.sql` -- checks the profiles no-email-username migration (superseded by
  the public-aliases one)
- `verify_profiles_public_aliases.sql` -- checks the profiles public-aliases migration on the live project
- `fix_rls_policies.sql` -- Supabase fix: row-level-security policies use the `authenticated` role instead
  of `public`

## Measurement and evaluation

Nothing here ships; these produce numbers or decks for a decision.

- `bench_passage_build.py` -- measures a passage-index build (size and build cost per letter)
- `bench_passage_concurrency.py` -- concurrency and cold-start latency of the passage index (not referenced)
- `bench_passage_query.py` -- query-latency table for the passage index, warm and cold, per query length and
  policy
- `benchmark_search_compiler.py` -- compares compile time of generated search queries against an earlier
  implementation
- `eval_methods.py` -- runs the method comparison: incumbent chunk search against passage matching
- `analyze_paired_outcomes.py` -- paired comparison of two retrieval methods from per-query outcome dumps
- `compare_passage_policies.py` -- diffs two passage-matching policies on one query, by manuscript
- `probe_exclusive_depth.py` -- how far down the other method's list an exclusive find sits
- `sweep_passage_tradeoff.py` -- maps the passage engine's recall and precision tradeoff across its policy
  knobs
- `persist_candidate_lists.py` -- saves each method's ranked candidate list for a query panel
  (not referenced)
- `score_antiochus_deck.py` -- scores a parallels run against the adjudicated Megillat Antiochus deck
- `build_grading_deck.py` -- builds a blinded relation-grading deck comparing two retrieval methods
- `score_grading_deck.py` -- scores exported relation verdicts into per-method precision (the only place
  that unblinds)
- `build_display_deck.py` -- builds a stratified, blinded deck for grading a display policy
- `score_display_deck.py` -- scores that deck into weighted precision and per-query yield, per view
- `templates/grading_deck.html` -- the HTML template the grading deck builders fill in
- `measure_span_rarity.py` -- measures whether the 25-40 letter band is bimodal in rarity (it is not; kept
  to reproduce) (not referenced)
- `measure_witness_coverage.py` -- asks whether the witness instrument finds other manuscripts or only the
  source one
- `measure_responsa_wildcards.py` -- read-only measurements for the Responsa true-wildcard search
- `verify_responsa_wildcards.py` -- independent ground truth for Responsa search on the real data
- `verify_compound_conditions.py` -- gate G8: Composition Search conditions on the real installed
  letter-level index
- `measure_arabic_readings.py` -- measures an Arabic-dictionary layer beside the Blau dictionary on real
  pages
- `arabic_layer_dev_documents.json` -- the 300 PGP documents the Arabic-layer methods were shaped on, pinned
  so they stay out of scoring
- `arabic_layer_openiti_sample.json` -- pinned inputs of the Arabic readings measurement (sources and seeded
  sample)
- `measure_blau_close_spellings.py` -- measures "close spellings" for the Blau lookup against pages with a
  human edition
- `measure_dictionary_interchange.py` -- measures what the tsade/tet exchange gains and costs in the
  dictionary lookups
- `measure_dictionary_stems.py` -- measures the generated verb forms against the dictionaries' own answers
- `draw_dictionary_stems_sample.py` -- draws the graded click sample for cards found by verb form
- `score_dictionary_stems_sample.py` -- scores that graded sample
- `evaluate_friedman.py` -- evaluates the Friedman dictionary's search before any release (automatic
  measures, read-only)
- `analyze_char_merges.py` -- compares V0.7 and V0.8 HTR versions and finds letter merges and splits (Hebrew
  description)
- `sample_fjms_translations.py` -- draws a reproducible random sample of FJMS automatic translations for a
  quality audit
- `export_translation_audit_sample.py` -- exports stratified translation audit samples from the sidecars for
  human review (not referenced)
- `compare_few_shot.py` -- compares the translation API with default prompts against custom few-shot prompts

## Audits and one-off repairs

Run once, or when the data they check changes. Most change nothing unless told to.

- `audit_cudl_saved_work.py` -- finds saved joins and puzzles whose fragments' Cambridge item changed;
  changes nothing
- `audit_leading_zero_collisions.py` -- audits Cambridge variants for collisions caused by leading-zero
  collapse
- `audit_nli_attribution.py` -- asserts no row mislabelled as Oxford matches the NLI pattern; read-only
- `audit_shelfmark_tree.py` -- lists what in a built shelf tree a reader would find incoherent
  (not referenced)
- `report_author_issues.py` -- reports what the author surface still needs; adds nothing
- `export_work_authors.py` -- exports every work with its title and author for review and correction
- `apply_work_author_rulings.py` -- applies rulings about work authors and titles to the review database
- `scan_cudl_coverage_phase86.py` -- bridge-aware scan of Cambridge classmark coverage, in tiers
- `scan_cudl_orphans.py` -- scans for Cambridge classmarks absent from `libraries.csv`
- `validate_ie_volume_map.py` -- validates the IE volume map against live NLI IIIF manifests on a stratified
  sample
- `debug_ts_ns_158_112_image_alignment.py` -- one-shot diagnostic for an image-versus-text misalignment on
  one shelfmark (not referenced)
- `debug_full_gui.py` -- no description in the file (code: a Qt window that downloads one test image)
  (not referenced)
- `fix_missing_library_codes.py` -- assigns library codes to `libraries.csv` records that lack one, by
  call-number pattern (not referenced)
- `fix_nli_oxford_mislabel.py` -- fixes NLI rows labelled Oxford in `libraries.csv` (`--dry-run` or
  `--apply`)
- `fix_shelfmark_sysid_mismatch.py` -- fixes sys_ids mapped to several different shelfmarks in
  `libraries.csv`
- `fix_fjms_source_names.py` -- names the book behind each FJMS record that says only "Books"
- `fix_instatution_sources.py` -- fixes catalogue rows whose source name was imported with a typo
- `repair_lost_transcriptions.py` -- restores `documents.transcription` values that a bulk upsert erased
  (not referenced)
- `restore_pgp_translations.py` -- puts a withheld `pgp_translations` table back into `pgp.db`
- `update_doc_relation.py` -- fills the `doc_relation` column from `transcriptions_linked.csv`
- `cleanup_duplicate_lists.py` -- removes duplicate lists a sync problem created in Supabase
- `delete_corrections.py` -- lists and deletes corrections in the database (not referenced)
- `assign_puzzle_draft_owners.py` -- gives saved Fragment Puzzle drafts without an owner an owner key
- `create_admin.py` -- creates an admin user (not referenced)
- `promote_to_admin.py` -- promotes an existing user to admin (not referenced)

## Data import and export

- `fetch_pgp_metadata.py` -- downloads Princeton's PGP metadata exports into `pgp_data/`, pinned to one
  commit
- `pgp_transcriptions_export.py` -- exports PGP transcriptions and links them to system numbers
- `import_pgp_documents.py` -- imports PGP documents into Supabase (replaced by `import_pgp_full.py`)
- `import_document_sources.py` -- imports all transcription and translation sources into `document_sources`
  (replaced too)
- `import_pgp_full.py` -- full multi-pass PGP import into Supabase (documents, fragments, footnotes,
  sources)
- `import_pgp_sections.py` -- imports per-canvas PGP sections from the pgp-text HTML files
- `import_base_versions.py` -- imports V0.7 and V0.8 transcriptions into the TranscriptionVersion table
  (not referenced)
- `import_jts_dpul.py` -- imports JTS/Princeton catalog data into the NLI crossref sidecar, searching per
  shelfmark
- `import_jts_dpul_v2.py` -- same, but walks the whole Princeton collection listing instead (replaces v1)
- `import_manchester_luna.py` -- imports Manchester LUNA collection ids into the NLI crossref sidecar
- `import_katz_images.py` -- rebuilds `shared/katz_images.csv` from Penn Digital Collections and the NLI
  crossref
- `fist_shelfmarks_export.py` -- exports shelfmarks from FIST for items not in `libraries.csv`
- `generate_fist_gap_csv.py` -- writes CSV rows for FIST manuscripts missing from `libraries.csv`
- `generate_synthetic_rows.py` -- generates synthetic `libraries.csv` rows for inventories known to
  FJMS/FIST but absent from it
- `extract_libraries_english.py` -- extracts English titles from bilingual records into
  `libraries_translations.db`
- `extract_library_codes.py` -- extracts library codes from `libraries.csv` call numbers into a new column
  (not referenced)
- `prepare_corpus.py` -- strips text files to a list of Hebrew words only, one per line (Hebrew description)
- `translate_libraries_titles.py` -- batch-translates Hebrew-only library titles with the Dicta translation
  API
- `translate_library_titles_en2he.py` -- batch-translates English library titles to Hebrew
- `translate_oxford_metadata.py` -- batch-translates Oxford metadata (title, contents, provenance) to Hebrew
- `translate_catalog_freedesc_en2he.py` -- batch-translates English catalogue free descriptions to Hebrew
- `translate_fjms_catalog.py` -- batch-translates FJMS catalogue field gaps between Hebrew and English
- `translate_fjms_catalog_text.py` -- batch-translates FJMS running titles, full texts and textual frames
- `translate_fjms_free_desc.py` -- batch-translates FJMS free descriptions (and, scaffolded, bibliography
  entries)
- `translate_pgp_descriptions.py` -- batch-translates PGP document descriptions into the `pgp_translations`
  table
- `run_translate.py` -- wrapper that runs `translate_libraries_titles.py` reliably on Windows
  (not referenced)
- `shelfmark_tree_left_out.csv` -- no description in the file (a CSV of sys_id, shelfmark and the sys_id
  kept)

## Anything else

- `shelfmark_join.py` -- one definition of "these two strings are the same manuscript" for joining result
  sets
- `create_og_image.py` -- generates the Open Graph preview image (not referenced)
- `preview_background_removal.py` -- interactive preview of background removal for the Fragment Puzzle, with
  a threshold slider (not referenced)
- `puzzle_local_helper.py` -- small localhost helper for puzzle image experiments (proof of concept)
  (not referenced)
- `rebrand.py` -- quick tool to rename the app throughout, or restore the name (not referenced)
