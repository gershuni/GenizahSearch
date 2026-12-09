# Codebase Index

> Last updated: 2026-09-27

Auto-generated index of classes and methods. New sections for modules can be
appended via `python scripts/gen_code_index_section.py <file.py> ...` (walks
Python AST and emits markdown in the existing style).

**Phase 77 (Serializer & JSON Export) added** `shared/search_serializer.py` —
single source of truth for the Claude-friendly JSON payload shape consumed by
the new `/api/export/json` and `/api/export/parallels/json` download handlers
(and Phase 78+ `/api/search` / `/api/parallels`). See its dedicated section
below alongside the other `shared/` service modules.

**v7.9 decomposition (Phases 67–74) added the following modules** — see the
"v7.9 Decomposed Modules" section below for their class / function indexes:

- Desktop: `desktop/widgets.py`, `desktop/title_helpers.py`,
  `desktop/image_loader.py`, `desktop/result_dialog.py`,
  `desktop/dialogs_filter.py`, `desktop/dialogs_scholarly.py`,
  `desktop/viewers.py`, `desktop/puzzle.py`, `desktop/vs_cache.py`
- Web: `web/pages/search_state.py`, `web/pages/search_results.py`,
  `web/pages/browse_state.py`, `web/pages/browse_enrichment.py`,
  `web/search_bootstrap.py` (and, since PR #436, `web/search_runs.py`)

(The `## genizah_app.py` and `## genizah_core.py` sections were since refreshed by
the v8.3.0 pass below; `web/pages/search.py` / `web/pages/browse.py` are large and
not separately indexed here — grep them directly.)

**v8.3.0 God-File Decomposition (Phases 122-127) refreshed the `genizah_core.py`
and `genizah_app.py` sections below and added new `shared/*` + `desktop/*` sections.**
`genizah_core.py` is now a thin (~755-line) re-export facade — search, metadata,
variants, codicological, Responsa, joins/lists managers, browse-map utils, text
normalization, the indexer, and the SearchEngine/LabEngine/LabSettings classes now
live in `shared/*.py` (see the "v8.3.0 Decomposed Modules" section). Desktop dialog/
widget/update-UI classes moved to `desktop/settings_dialogs.py`, `desktop/ui_widgets.py`,
and `desktop/update_ui.py`. `genizah_core.X is shared.Y.X` and `genizah_app.X is
desktop.Y.X` identity holds via the facades.

## genizah_app.py

- **Function** `space_scroll_action` (Line 135) — Pure decision for desktop results-table Space-scroll.
- **Function** `paused_seconds` (Line 168) — Seconds spent parked, INCLUDING a pause that is still in progress.
- **Function** `effective_elapsed` (Line 184) — Working seconds elapsed: monotonic span minus parked time, never negative.
- **Class** `_PauseCtx` (Line 201) — Pause UI state for ONE operation (the search tab, or the composition tab).
    - Method `__init__` (Line 213)
    - Method `reset_for_run` (Line 223)
    - Method `elapsed` (Line 232) — Working-time elapsed for this operation, excluding parked time.
    - Method `accepts_ack` (Line 239) — Whether a queued pause acknowledgement belongs to the live pause.
- **Function** `_aggregate_local_pages_with_separators` (Line 260) — Phase 96 NEW-2 D-14: aggregate page texts with labeled separators.
- **Class** `LabPanel` (Line 332)
    - Method `__init__` (Line 333)
    - Method `set_engine` (Line 346)
    - Method `enable_controls` (Line 353)
    - Method `init_ui` (Line 356)
    - Method `refresh_values` (Line 465)
    - Method `on_change` (Line 481)
    - Method `open_scoring` (Line 496)
    - Method `_mark_rebuild_required` (Line 501)
    - Method `run_rebuild` (Line 509)
    - Method `on_rebuild_progress` (Line 541)
    - Method `on_rebuild_error` (Line 544)
    - Method `on_rebuild_finished` (Line 549)
- **Function** `log_tls_relaxation_notice` (Line 560) — Log once that TLS verification is intentionally disabled for thumbnail fetches.
- **Function** `_get_catalog_filter_sets` (Line 578) — Return ``(pgp_link_sys_ids, edition_sys_ids)`` (both sets).
- **Function** `reset_catalog_filter_sets` (Line 604) — Invalidate the cached catalog availability sets so the next filtered query
- **Class** `_CatalogRefreshWorker` (Line 612) — Background worker for catalog browse DB queries (authors/works/results).
    - Method `__init__` (Line 621)
    - Method `run` (Line 650)
- **Class** `_CatalogFacetWorker` (Line 697) — Background worker that computes per-library facet counts for the catalog dialog.
    - Method `__init__` (Line 711)
    - Method `run` (Line 730)
- **Function** `_format_list_star` (Line 762)
- **Function** `_build_search_results_xlsx_bytes` (Line 778) — Build the 4-sheet workbook bytes for desktop xlsx search-results export.
- **Function** `_local_page_label` (Line 1194) — D-02 page label for a LOCAL result. ``chunk_locator`` is used VERBATIM
- **Function** `_build_export_data_row` (Line 1208) — Build one 7-column data_rows entry for export_results.
- **Function** `_csv_extra_cols` (Line 1246) — Return the extra (Filepath, Page) pair for LOCAL rows in a mixed CSV.
- **Function** `_local_parent_folder` (Line 1263) — Parent-folder name from a LOCAL filepath, separator-agnostic.
- **Function** `_format_txt_local_block` (Line 1277) — Return the TXT block string for a LOCAL result (Phase 103 D-09).
- **Function** `_format_txt_genizah_block` (Line 1316) — Return the TXT block string for a Genizah result.
- **Function** `_show_ok_notice` (Line 1341) — QMessageBox.information/.warning (`kind` is 'information' or
- **Function** `_report_failed_relaunch` (Line 1355) — The language restart could not start the new copy (relaunch_if_requested's
- **Function** `_telemetry_result_bucket` (Line 1365) — Coarse result-count bucket for Phase 114 telemetry (D-07/D-08).
- **Class** `GenizahGUI` (Line 1380) — Main application window orchestrating search, browsing, and indexing.
    - Method `__init__` (Line 1419)
    - Method `_report_lists_load_problem` (Line 1629) — Tell the user when lists.pkl could not be read at startup.
    - Method `_watch_lists_saves` (Line 1690) — Hear about lists.pkl saves that fail, whichever thread ran them.
    - Method `_on_lists_save_state` (Line 1711) — A lists.pkl save failed (saved False) or landed again (saved True).
    - Method `_lists_file_path` (Line 1744)
    - Method `_lists_not_saved_line` (Line 1747) — The status-bar line shown while saves do not reach lists.pkl.
    - Method `start_background_init` (Line 1755)
    - Method `on_startup_finished` (Line 1764)
    - Method `_sync_telemetry_identity` (Line 1905) — Reconcile PostHog identity against the live Supabase session.
    - Method `_run_startup_telemetry_coordinator` (Line 1930) — Single boot/opt-in sequence: consent → identity-sync → session_start.
    - Method `_telemetry_ready` (Line 1989) — Producer gate: True only after the coordinator's session_start branch ran.
    - Method `_emit_feature_opened` (Line 2001) — Centralized desktop_feature_opened producer (D-03 / D-04 / REVIEWS MEDIUM-9).
    - Method `_setup_active_ping` (Line 2034) — Wire daily active-user heartbeat (D-16 / USAGE-04).
    - Method `_on_app_state_changed` (Line 2057) — Focus/resume handler — fires heartbeat on app activation.
    - Method `_maybe_emit_active_ping` (Line 2077) — Emit desktop_active_ping at most once per UTC day, active-only (USAGE-04 / D-16).
    - Method `_maybe_flush_perf_summary` (Line 2114) — Periodically flush the per-session perf accumulator (Phase 115 D-04/D-05/KQ-4).
    - Method `_check_shelfmark_completer_ready` (Line 2144)
    - Method `setup_shelfmark_completer` (Line 2152) — Initialize the shelfmark autocomplete with data from csv_bank and Parts.
    - Method `init_ui` (Line 2208)
    - Method `_update_corner_login_state` (Line 2392) — Update the login button (and its side-menu twin) based on login state (and Sync lists now,
    - Method `_set_lists_sync_now_enabled` (Line 2406)
    - Method `_set_active_tab` (Line 2414) — Set the active tab programmatically without emitting telemetry.
    - Method `_on_tab_changed` (Line 2431) — Handle tab change events.
    - Method `_corner_login_clicked` (Line 2485) — Login, or -- logged in -- the account menu, under the button clicked
    - Method `_show_login_dialog` (Line 2492)
    - Method `_show_register_dialog` (Line 2505)
    - Method `_do_logout` (Line 2516) — Sign out. Returns at once: the last list upload runs on the runner, and the
    - Method `_finish_logout` (Line 2567) — The second half of a sign-out; runs once per sign-out.
    - Method `_logout_notice_paragraphs` (Line 2632) — What the sign-out notice says about the lists, beyond "You have been logged out.".
    - Method `_lists_sync_account` (Line 2681) — The signed-in account's UUID, or None.
    - Method `_enable_lists_cloud_sync` (Line 2702) — Turn list sync on for the signed-in account, then offer the sync choice.
    - Method `_on_lists_preview` (Line 2756) — The preview of the account's lists arrived: offer the sync choice if needed.
    - Method `_sync_dialog_allowed` (Line 2813) — Whether a list-sync question (the sync choice, the website-removal prompt)
    - Method `_offer_lists_sync_dialog` (Line 2824) — Show the sync choice now if the screen is free, else hold it and look again.
    - Method `_recheck_held_lists_dialog` (Line 2838)
    - Method `_drop_held_lists_dialog` (Line 2856)
    - Method `_show_lists_sync_choice` (Line 2866) — The sync choice. Closed without an action (Skip), uploads continue: one now.
    - Method `_sync_error_text` (Line 2872) — A failed sync `result`'s message, in the interface language.
    - Method `_too_long_notes_line` (Line 2889) — The line about notes too long to update in the account. While lists.pkl
    - Method `_sync_note_lines` (Line 2897) — Lines about notes to add to a sync result message, success or failure.
    - Method `_show_lists_sync_dialog` (Line 2924) — Show dialog to let user choose how to sync lists. Returns its exec() result:
    - Method `_lists_sync_runner` (Line 3023) — The window's one ListsSyncRunner (desktop/lists_sync_runner.py), made on first use.
    - Method `_close_lists_sync_progress` (Line 3037) — Close a list-sync progress dialog without it cancelling its job:
    - Method `_lists_sync_status` (Line 3052) — A list-sync line on the window's status bar (seen from every tab).
    - Method `_do_sync_action` (Line 3059) — Run the chosen sync action on the list-sync worker, behind a progress
    - Method `_on_lists_sync_progress` (Line 3083) — The runner's progress for one job: 'start' (a queued job's turn came),
    - Method `_on_lists_sync_done` (Line 3101) — A sync-dialog action ended (UI thread): say how it went.
    - Method `_on_lists_auto_done` (Line 3193) — An automatic upload ended (UI thread): the website-removal prompt for
    - Method `_offer_web_removals` (Line 3217) — Ask about entries the website removed from a list (desktop/lists_web_removals_dialog.py).
    - Method `_recheck_web_removal_offer` (Line 3265)
    - Method `_stop_web_removal_offer` (Line 3268)
    - Method `_web_removal_entry` (Line 3278) — (item_id, list_id, shelfmark text, list name) for one row of the prompt.
    - Method `_show_discoveries_dialog` (Line 3295)
    - Method `_show_create_discovery_dialog` (Line 3303)
    - Method `_show_all_corrections_dialog` (Line 3328)
    - Method `_show_my_corrections_dialog` (Line 3332)
    - Method `_show_my_comments_dialog` (Line 3339)
    - Method `_browse_toggle_edit_mode` (Line 3352) — Toggle edit mode for inline corrections.
    - Method `_browse_on_text_changed` (Line 3383) — Handle text changes in edit mode.
    - Method `_browse_cancel_edit` (Line 3415) — Cancel edit mode and restore original text.
    - Method `_browse_exit_edit_mode` (Line 3434) — Exit edit mode without restoring text (after successful submit).
    - Method `_browse_save_correction` (Line 3449) — Save the inline correction.
    - Method `_browse_change_version` (Line 3592) — Change between text versions.
    - Method `_browse_load_version` (Line 3608) — Load and display a specific version.
    - Method `_browse_markers_are_ours` (Line 3698) — Are the asterisks in ``text`` search markers, or the page's own?
    - Method `_browse_mark_search_hits` (Line 3726) — Re-derive the `*...*` search-hit markers from `browse_highlight_pattern`.
    - Method `_browse_original_display_text` (Line 3743) — The V0.8 text to re-render, WITH its search-hit markers when we have them.
    - Method `_browse_display_version_text` (Line 3766) — Display version text in the browse text area.
    - Method `_displayed_folio_label_for_pgp` (Line 3790) — Folio label ('1r','2v',…) of the image at the current browse page.
    - Method `_displayed_page_for_pgp` (Line 3810) — (_browse_folio_images, 1-based displayed page, total pages).
    - Method `_displayed_fgp_image_number_for_pgp` (Line 3827) — FGP image number (fgp_image_number_id) of the image at the current page.
    - Method `_populate_pgp_combo` (Line 3841) — Build combo items with PGP editions and translations grouped.
    - Method `_browse_full_htr_text` (Line 4005) — Whole-manuscript HTR (V0.8) text — all folios concatenated — for the
    - Method `_auto_select_pgp_edition` (Line 4022) — Select the combo item matching the shared default-source policy.
    - Method `_check_document_community_status` (Line 4088) — Check if document has comments and load available versions.
    - Method `_browse_add_comment` (Line 4264) — Open comment dialog for current document.
    - Method `_browse_view_corrections` (Line 4289) — View corrections for current document.
    - Method `_browse_view_comments` (Line 4312) — View comments for current document.
    - Method `_browse_view_joins` (Line 4333) — View joined fragments for current document.
    - Method `_browse_view_visual_similarity` (Line 4376) — REROUTED (Phase 109, D-10): open the Join Workbench with the Visual source auto-loaded.
    - Method `_enrich_vs_suggestions` (Line 4401) — Enrich raw VS suggestions with shelfmark, library_code, domain from csv_bank/fjms.
    - Method `_on_vs_fetch_complete` (Line 4426)
    - Method `_show_vs_dialog` (Line 4436) — Create and show the enriched Visual Similarity workbench dialog.
    - Method `_vs_navigate_to` (Line 4890) — Navigate browse to a VS partner manuscript.
    - Method `_vs_open_joins_with_partner` (Line 4910) — Open JoinsDialog with fragment A (original) and fragment B (partner) pre-filled.
    - Method `_vs_add_to_puzzle` (Line 4932) — Add a VS partner to the Fragment Puzzle.
    - Method `_vs_get_partners` (Line 4945) — Get VS partner sys_ids from local DB, cache, or server (synchronous).
    - Method `_search_in_visual_suggestions` (Line 4972) — Restrict search to visual similarity partner pool ('Search in VS' action).
    - Method `_browse_visual_suggestions` (Line 5006) — Show VS partner pool as a result set by running a wildcard search restricted to partners.
    - Method `_clear_vs_restriction` (Line 5036) — Clear the visual similarity search restriction.
    - Method `_update_vs_breadcrumb` (Line 5045) — Show or hide the VS restriction breadcrumb in the search area.
    - Method `_update_joins_dropdown` (Line 5074) — Update the joins dropdown menu with connected fragments.
    - Method `_on_joins_menu_show` (Line 5303) — Called when joins menu is about to show - trigger sync and update.
    - Method `_navigate_to_joined_fragment` (Line 5314) — Navigate to a joined fragment in browse tab.
    - Method `_show_results_context_menu` (Line 5322) — Show context menu for search results with community options.
    - Method `_context_view_document` (Line 5456) — Navigate to browse tab for this document.
    - Method `_context_submit_correction` (Line 5463) — Open correction dialog from context menu.
    - Method `_context_add_comment` (Line 5475) — Open comment dialog from context menu.
    - Method `_context_view_corrections` (Line 5487) — View corrections from context menu.
    - Method `_context_view_comments` (Line 5498) — View comments from context menu.
    - Method `_context_share_discovery` (Line 5507) — Share discovery from context menu.
    - Method `toggle_language` (Line 5522)
    - Method `create_search_tab` (Line 5573)
    - Method `set_results_loading` (Line 6311) — Toggle the search results placeholder while components initialize.
    - Method `create_composition_tab` (Line 6317)
    - Method `create_browse_tab` (Line 6881)
    - Method `browse_toggle_lists_panel` (Line 7538) — Toggle the browse lists side panel.
    - Method `browse_set_lists_panel_visible` (Line 7542) — Show or hide the browse lists side panel.
    - Method `browse_refresh_lists_panel` (Line 7577) — Refresh the lists tree and items list in the browse panel.
    - Method `browse_on_list_selected` (Line 7614) — Handle selection of a list in the browse lists panel.
    - Method `browse_on_list_item_clicked` (Line 7664) — Open a list item in the browse tab using FL/Image ID lookup.
    - Method `_browse_append_printed_badge` (Line 7709) — Append printed material badge to browse info label text if applicable.
    - Method `_start_browse_enrichment` (Line 7729) — Centralized enrichment launch — disconnects stale worker, bumps generation counter,
    - Method `_build_nli_iiif_url_for_page` (Line 7792) — Build a direct NLI IIIF URL for (sys_id, page_idx).
    - Method `_is_cambridge_display` (Line 7859) — Return True iff display_meta looks like a CUDL-Cambridge source.
    - Method `_resolve_cambridge_page_or_fallback` (Line 7881) — Compute (display_meta, idx) for a Cambridge CUDL page using
    - Method `_switch_browse_viewer_to_nli_for_page` (Line 7957) — Flip the browse viewer to NLI and jump to a positional page.
    - Method `_restore_browse_viewer_to_ext` (Line 8005) — Restore the browse viewer to CUDL after an auto-fallback.
    - Method `_resolve_cambridge_navigation_index` (Line 8046) — Side-aware index lookup for prev/next navigation on CUDL.
    - Method `on_browse_enriched_loaded` (Line 8098)
    - Method `_on_browse_pgp_loaded` (Line 8471) — Handle PGP sources loaded from background thread.
    - Method `_on_browse_pgp_error` (Line 8555) — Handle PGP source fetch error -- silently fall back to existing behavior.
    - Method `_build_pgp_extended_info_html` (Line 8564) — Build HTML for PGP metadata section in extended info panels.
    - Method `_build_fjms_domain_html` (Line 8662) — Build HTML for FJMS domain classifications in extended info.
    - Method `_build_fjms_catalog_html` (Line 8705) — Build HTML for FJMS catalog metadata in extended info.
    - Method `_build_catalog_refs_html` (Line 8791) — Build HTML for FIST catalog cross-references in extended info.
    - Method `_build_secondary_metadata_html` (Line 8812) — Build HTML for secondary metadata (source names, collection, storage).
    - Method `_build_browse_enriched_html` (Line 8852) — Build HTML for KTI/Oxford/Cambridge enrichment data in Browse extended info.
    - Method `_browse_toggle_extended_info` (Line 9074) — Toggle browse tab extended info panel visibility.
    - Method `_show_fjms_bibliography_dialog` (Line 9081) — Open the FJMS bibliography dialog.
    - Method `_show_nli_bibliography_dialog` (Line 9094) — Open the NLI bibliography dialog.
    - Method `_show_fjms_catalog_dialog` (Line 9107) — Open the FJMS catalog records dialog from Browse tab (lazy fetch).
    - Method `_show_browse_measurements_dialog` (Line 9136) — Open measurements dialog from Browse tab (lazy fetch on first click).
    - Method `_on_browse_ext_link_clicked` (Line 9159) — Handle clicks on links in browse tab extended info.
    - Method `_search_toggle_translations` (Line 9189) — Toggle show_translations from search tab toolbar button.
    - Method `_refresh_search_titles` (Line 9209) — Refresh title column in search results to reflect translation state.
    - Method `_browse_toggle_translations` (Line 9222) — Toggle show_translations from browse tab toolbar button.
    - Method `_refresh_browse_title` (Line 9245) — Refresh the browse info label to reflect current show_translations state.
    - Method `_handle_toggle_trans` (Line 9256) — Toggle translated/original text by rebuilding the PGP HTML section.
    - Method `_refresh_browse_extended_info` (Line 9276) — Refresh the browse extended info panel (after toggling show_translations).
    - Method `_start_field_translation` (Line 9320) — Start an on-demand field translation via Dicta API.
    - Method `_get_field_original_text` (Line 9367) — Extract the original English text for a field key from stored metadata.
    - Method `_on_field_translated` (Line 9411) — Handle completed field translation — refresh the relevant panel.
    - Method `_navigate_to_catalog_browse` (Line 9437) — Navigate to the catalog browse tab with the specified filter pre-set.
    - Method `_apply_pending_catalog_nav` (Line 9475) — Apply a pending domain selection after async tree load completes.
    - Method `_catalog_select_domain_in_tree` (Line 9490) — Select a domain in the catalog browse domain tree by its English key.
    - Method `_browse_display_pgp_text` (Line 9508) — Display PGP edition/translation text with proper directionality.
    - Method `_browse_refresh_pgp_for_page` (Line 9533) — Re-fetch PGP/FGP sources for current page (called on page change within same manuscript).
    - Method `_on_browse_link_clicked` (Line 9565) — Handle clicks on internal links in browse text (View All and Reading Desk modes).
    - Method `_browse_enter_reading_desk` (Line 9621) — Enter reading desk mode with the given fragments.
    - Method `_browse_rd_enrich_entry` (Line 9729) — Ensure meta_mgr.nli_cache[sys_id] has image metadata for the reading desk.
    - Method `_browse_rd_on_sources_loaded` (Line 9790) — Handle PGP sources loaded from ReadingDeskWorker.
    - Method `_browse_exit_reading_desk` (Line 9806) — Exit reading desk mode and restore normal browse view.
    - Method `_browse_add_to_view` (Line 9861) — Handle 'Add to View' button click -- enter reading desk or add a manuscript.
    - Method `_browse_add_to_puzzle` (Line 9933) — Add current browse manuscript to the puzzle canvas.
    - Method `_browse_open_join_workbench` (Line 9954) — Browse tab entry point for the Join Workbench. D-03 #2.
    - Method `_browse_rd_add_entry` (Line 9975) — Add a single manuscript entry to the reading desk (duplicate-safe).
    - Method `_browse_rd_add_by_shelfmark` (Line 10040) — Add a manuscript to the reading desk by shelfmark (toolbar input).
    - Method `_browse_rd_add_from_list` (Line 10088) — Show the browse lists panel so items can be added to reading desk.
    - Method `_browse_open_joins_in_reading_desk` (Line 10092) — Open all joined fragments in the reading desk.
    - Method `_browse_open_pgp_joins_in_reading_desk` (Line 10176) — Open PGP multi-fragment joined document in reading desk.
    - Method `_browse_rd_render` (Line 10203) — Render reading desk: stacked texts in text pane, stacked images in viewer pane.
    - Method `_browse_rd_render_images` (Line 10332) — Render stacked images in the viewer pane (right side of browse splitter).
    - Method `_browse_rd_disconnect_sync` (Line 10471) — Disconnect sync scroll handlers without affecting other signal connections.
    - Method `_browse_rd_setup_sync_scroll` (Line 10488) — Set up proportional scroll synchronization between text and image panes.
    - Method `_browse_rd_restore_normal_view` (Line 10536) — Hide reading desk image scroll and restore normal viewer.
    - Method `_browse_rd_remove_entry` (Line 10548) — Remove a fragment entry from the reading desk and re-render or exit.
    - Method `_browse_rd_show_version_dialog` (Line 10558) — Show a dialog to select PGP version source for a specific fragment.
    - Method `toggle_browse_view_all` (Line 10615)
    - Method `on_browse_page_combo_changed` (Line 10631)
    - Method `_on_browse_volume_changed` (Line 10648) — Handle volume selector change — switch to a different IE's pages and images.
    - Method `_refresh_browse_images_for_volume` (Line 10665) — Launch lightweight manifest-only worker for volume switch (no full enrichment).
    - Method `_on_volume_manifest_loaded` (Line 10691) — Handle volume manifest fetch result — update image viewer for the active volume.
    - Method `toggle_browse_image` (Line 10779)
    - Method `_set_browse_image_pane_visible` (Line 10783) — Phase 95 D-27 helper — programmatic equivalent of toggle_browse_image.
    - Method `browse_search_parallels` (Line 10795)
    - Method `browse_add_to_list` (Line 10828) — Add current manuscript to a list.
    - Method `_set_last_browse_field` (Line 10842)
    - Method `browse_load_page` (Line 10845) — Load single page text and sync viewer.
    - Method `_apply_browse_highlights` (Line 10858)
    - Method `browse_load_all` (Line 10877) — Load all pages into the text browser for continuous scrolling.
    - Method `browse_save_full` (Line 11055)
    - Method `create_catalog_browse_tab` (Line 11113) — Create the 'Browse by Identification' tab with domain tree, author/work search, and results table.
    - Method `_catalog_refresh` (Line 11470) — Main refresh: re-fetch results with current filters + pagination, update UI.
    - Method `_catalog_update_text_summary` (Line 11583) — Update the human-readable text filter summary label.
    - Method `_catalog_refresh_authors` (Line 11601) — Fetch authors scoped to current domain, update author list widget.
    - Method `_catalog_filter_authors` (Line 11610) — Filter author list widget based on current text input.
    - Method `_catalog_refresh_works` (Line 11634) — Fetch works scoped to current domain + author, update works list widget.
    - Method `_catalog_filter_works` (Line 11646) — Filter works list widget based on current text input.
    - Method `_catalog_on_domain_select` (Line 11672) — Handle domain tree item click.
    - Method `_catalog_start_async_refresh` (Line 11685) — Run catalog browse refresh in a background thread (never blocks UI).
    - Method `_catalog_on_async_refresh_done` (Line 11721) — Handle results from background refresh thread.
    - Method `_catalog_on_author_select` (Line 11803) — Handle author list item click.
    - Method `_catalog_on_work_select` (Line 11816) — Handle work list item click.
    - Method `_catalog_on_date_changed` (Line 11827) — Handle date From/To input change.
    - Method `_catalog_on_undated_changed` (Line 11842) — Handle include-undated checkbox toggle.
    - Method `_catalog_set_century` (Line 11849) — Set date range to a single century and refresh.
    - Method `_catalog_set_century_range` (Line 11856) — Set date range spanning multiple centuries and refresh.
    - Method `_catalog_clear_date` (Line 11863) — Clear date filter state and UI.
    - Method `_catalog_add_text_term` (Line 11872) — Add the current text input as a filter term with the selected mode.
    - Method `_catalog_remove_text_term` (Line 11890) — Remove a text filter term and refresh.
    - Method `_catalog_render_text_chips` (Line 11903) — Re-render the inline text filter chips below the input in the sidebar.
    - Method `_catalog_update_avail_filter_btns` (Line 11925) — Set the PGP / scholarly-transcription filter button labels + colors
    - Method `_catalog_cycle_pgp_filter` (Line 11949) — Cycle the PGP availability filter: all -> has_pgp -> no_pgp -> all.
    - Method `_catalog_cycle_editions_filter` (Line 11957) — Cycle the scholarly-transcription filter: all -> has_edition -> no_edition -> all.
    - Method `_open_catalog_library_dialog` (Line 11965) — Open LibraryFilterDialog (GAP-G) and apply the selection (dual-mode, DMF-07).
    - Method `_catalog_update_library_filter_btn` (Line 12027) — Update the library filter button label + colour to reflect the selection.
    - Method `_catalog_remove_filter` (Line 12071) — Remove a specific filter (or all) and refresh.
    - Method `_resolve_catalog_author_display` (Line 12144) — Resolve author value to display name from cached authors list.
    - Method `_resolve_catalog_work_display` (Line 12154) — Resolve work value to display name from cached works list.
    - Method `_catalog_update_chips` (Line 12164) — Update the active filter chips bar.
    - Method `_catalog_build_browse_filters` (Line 12284) — Build pre_search_filters dict from all active catalog browse filters.
    - Method `_catalog_search_in_results` (Line 12305) — Navigate to search tab with browse filters as pre-search filters.
    - Method `_catalog_parallels_in_results` (Line 12349) — Navigate to composition tab with browse filters as pre-search filters.
    - Method `_catalog_view_result` (Line 12391) — Double-click result row: open ResultDialog with prev/next navigation.
    - Method `_catalog_view_result_by_row` (Line 12395) — Open ResultDialog for the catalog browse result at the given row.
    - Method `_catalog_browse_manuscript_by_row` (Line 12423) — Navigate to Browse by Shelfmark tab for the given row.
    - Method `_catalog_on_cell_entered` (Line 12434) — Handle mouse hover on catalog results table rows for action button visibility.
    - Method `_catalog_next_page` (Line 12452) — Go to next page of results.
    - Method `_catalog_prev_page` (Line 12457) — Go to previous page of results.
    - Method `_catalog_populate_tree` (Line 12465) — Start async population of the domain tree. Never blocks main thread.
    - Method `_catalog_load_tree_from_cache` (Line 12482) — Load tree data from already-cached service (runs on main thread, instant).
    - Method `_catalog_render_tree` (Line 12498) — Render tree from pre-fetched data (runs on main thread via signal).
    - Method `create_lists_tab` (Line 12557) — Create the Personal Lists tab for managing starred manuscripts.
    - Method `lists_toggle_preview` (Line 12875) — Toggle the preview panel visibility.
    - Method `_normalize_fl_id` (Line 12879)
    - Method `_format_image_display` (Line 12883)
    - Method `_get_list_display_name` (Line 12886)
    - Method `_get_list_display_color` (Line 12894)
    - Method `lists_set_preview_visible` (Line 12904) — Show/hide preview panel with a slim collapsed bar.
    - Method `lists_refresh_all` (Line 12953) — Refresh the lists sidebar and current items view.
    - Method `_lists_auto_sync` (Line 12960) — Ask for an upload after a list change (if list sync is on).
    - Method `lists_refresh_sidebar` (Line 12976) — Refresh the lists tree in the sidebar.
    - Method `lists_handle_tree_reorder` (Line 13064) — Apply drag-and-drop changes to list/project order and assignment.
    - Method `lists_refresh_items` (Line 13103) — Refresh the items table for the current list.
    - Method `_get_recent_items_deduped` (Line 13225) — Return Recently Viewed items in view order, with true duplicates collapsed.
    - Method `lists_on_list_selected` (Line 13259) — Handle list selection in the sidebar.
    - Method `lists_on_item_clicked` (Line 13269) — Handle item click in the table.
    - Method `lists_on_item_checkbox_changed` (Line 13282) — Handle checkbox state change.
    - Method `lists_update_selection_label` (Line 13288) — Update the selection count label.
    - Method `lists_on_select_all_toggled` (Line 13302) — Toggle all checkboxes in the list table.
    - Method `lists_sync_select_all_checkbox` (Line 13316) — Sync 'Select All' checkbox state with row selections.
    - Method `lists_get_selected_item_ids` (Line 13340) — Get list of selected item ids.
    - Method `lists_show_item_details` (Line 13351) — Show details for a specific item.
    - Method `_lists_load_preview` (Line 13427) — Load text and image preview for an item.
    - Method `_lists_load_preview_image` (Line 13461) — Load image for preview panel.
    - Method `_lists_start_preview_download` (Line 13482) — Download and display preview image for lists panel.
    - Method `_lists_on_preview_image_loaded` (Line 13502) — Handle preview image loaded for lists panel.
    - Method `_lists_on_preview_image_failed` (Line 13515) — Handle preview image load failure for lists panel.
    - Method `_lists_cancel_preview_image_thread` (Line 13522)
    - Method `lists_clear_details` (Line 13528) — Clear the details panel and preview.
    - Method `lists_save_item_details` (Line 13554) — Save changes to the current item.
    - Method `lists_create_new_list` (Line 13563) — Create a new list.
    - Method `lists_create_new_project` (Line 13572) — Create a new project.
    - Method `lists_edit_current_list` (Line 13581) — Edit the current list name/color.
    - Method `lists_delete_current_list` (Line 13596) — Delete the current list.
    - Method `lists_duplicate_selected_list` (Line 13618) — Duplicate the current list.
    - Method `lists_merge_lists` (Line 13627) — Show dialog to merge lists.
    - Method `lists_cleanup_duplicates` (Line 13663) — Clean up duplicate lists created by sync bugs.
    - Method `_show_duplicate_conflict_dialog` (Line 13715) — Show dialog for user to resolve a duplicate list conflict.
    - Method `lists_show_trash` (Line 13774) — Show dialog with deleted lists (trash).
    - Method `_trash_restore` (Line 13836) — Restore selected list from trash.
    - Method `_trash_delete_permanently` (Line 13851) — Permanently delete selected list from trash.
    - Method `_trash_empty` (Line 13872) — Empty all trash.
    - Method `lists_move_selected_items` (Line 13887) — Move selected items to another list.
    - Method `lists_add_tag_to_selected` (Line 13917) — Add a tag to selected items.
    - Method `lists_add_tag_to_item` (Line 13932) — Add a tag to a specific item.
    - Method `lists_remove_selected_items` (Line 13944) — Remove selected items from current list.
    - Method `lists_remove_item_by_id` (Line 13965) — Remove a specific item from current list.
    - Method `lists_quick_view_item` (Line 13974) — Quick view the current item.
    - Method `lists_quick_view_by_id` (Line 13979) — Open quick view dialog for an item.
    - Method `lists_browse_item` (Line 14023) — Browse the current item in the Browse tab.
    - Method `lists_browse_by_id` (Line 14028) — Open an item in the Browse tab.
    - Method `_open_document_result_dialog` (Line 14044) — Open ResultDialog for a document by shelfmark or sys_id.
    - Method `_browse_document_by_shelfmark` (Line 14098) — Browse a document by shelfmark in the Browse tab.
    - Method `lists_copy_item_info` (Line 14105) — Copy current item info to clipboard.
    - Method `_lists_add_to_puzzle` (Line 14110) — Add a list item to the puzzle canvas.
    - Method `lists_copy_info_by_id` (Line 14123) — Copy item info to clipboard with format options.
    - Method `_do_copy_info` (Line 14141) — Actually copy the info to clipboard.
    - Method `lists_export_current_list` (Line 14180) — Export the current list.
    - Method `lists_import_list` (Line 14204) — Import a list from file.
    - Method `lists_show_list_context_menu` (Line 14238) — Show context menu for list items in sidebar.
    - Method `_rename_list` (Line 14354) — Rename a specific list.
    - Method `_delete_list` (Line 14369) — Delete a specific list.
    - Method `_duplicate_list` (Line 14392) — Duplicate a specific list.
    - Method `_export_list` (Line 14401) — Export a specific list (opens format menu).
    - `_export_list_format`, `_format_item_text`, `_export_as_text` / `_json` / `_excel` / `_word`, `_save_text_to_file`, `_copy_to_clipboard`, `_send_by_email` — class attributes bound to `desktop/list_export.py` (2026-12-05).
    - Method `lists_apply_filter` (Line 14641) — Apply filter to items table.
    - Method `show_add_to_list_menu` (Line 14647) — Show menu for adding items to a list.
    - Method `create_community_tab` (Line 14717) — Create the Community tab with panels for discoveries, corrections, and comments.
    - `_refresh_community_panels`, `_refresh_discoveries_panel`, `_refresh_corrections_panel`, `_refresh_comments_panel`, `_refresh_joins_panel`, `_on_community_fetched` — class attributes bound to `desktop/community_refresh.py`: the cache at once, every request on a worker (2026-12-09, GS-78).
    - Method `_update_community_header` (Line 16449) — The community header: who is signed in (the server's answer when a refresh has one; otherwise the account held here, no request).
    - Method `_filter_discoveries` (Line 15065) — Filter discoveries list by selected type.
    - Method `_populate_discoveries_list` (Line 15093) — Populate discoveries list from data.
    - Method `_populate_my_corrections_list` (Line 15182) — Populate my corrections list from data (only latest per document).
    - Method `_populate_all_corrections_list` (Line 15217) — Populate all corrections list from data (only latest per user per document).
    - Method `_populate_comments_list` (Line 15310) — Populate comments list from data.
    - Method `_discoveries_context_menu` (Line 15354) — Show context menu for discoveries list.
    - Method `_edit_discovery_from_list` (Line 15404) — Open edit dialog for discovery from context menu.
    - Method `_delete_discovery_from_list` (Line 15410) — Delete discovery from context menu.
    - Method `_toggle_pin_discovery` (Line 15426) — Toggle pin status from context menu.
    - Method `_toggle_hide_discovery` (Line 15434) — Toggle hide status from context menu.
    - Method `_corrections_context_menu` (Line 15445) — Show context menu for corrections list.
    - Method `_show_correction_details` (Line 15468) — Show correction details dialog.
    - Method `_comments_context_menu` (Line 15491) — Show context menu for comments list.
    - Method `_on_discovery_clicked` (Line 15509) — Handle discovery item double-click.
    - Method `_on_correction_clicked` (Line 15516) — Handle correction item double-click - open ResultDialog.
    - Method `_on_comment_clicked` (Line 15531) — Handle comment item double-click - open ResultDialog.
    - Method `_populate_joins_list` (Line 15632) — Populate joins list from data.
    - Method `_populate_puzzles_list` (Line 15665) — Populate puzzle list from published joins data.
    - Method `_on_puzzle_clicked` (Line 15688) — Handle double-click on a published puzzle — fork and open.
    - Method `_joins_context_menu` (Line 15702) — Show context menu for joins list.
    - Method `_on_join_clicked` (Line 15747) — Handle join item double-click - open Fragment A.
    - Method `_open_join_fragment` (Line 15755) — Open a fragment from a join - navigate to browse tab.
    - Method `_copy_join_shelfmarks` (Line 15766) — Copy join shelfmarks to clipboard.
    - Method `_delete_join_from_list` (Line 15772) — Delete a join from the community panel.
    - Method `_show_joins_feed_dialog` (Line 15791) — Show the full joins feed dialog.
    - Method `_open_puzzle_window` (Line 15804) — Open the puzzle canvas window (or bring existing one to front).
    - Method `_show_result_dialog` (Line 15814) — Open the Manuscript Viewer (ResultDialog) as an independent,
    - Method `_on_result_dialog_finished` (Line 15878) — Release the viewer once it has closed (any path: X, Esc, done()).
    - Method `_close_result_dialog` (Line 15887) — Close the open Manuscript Viewer, if any. Called at shutdown;
    - Method `add_to_puzzle` (Line 15901) — Add a fragment to the puzzle canvas. Opens puzzle window if needed.
    - Method `open_join_workbench` (Line 15936) — Open the Join Lab (no anchor required). Restores last session state if available.
    - Method `open_joins_workbench` (Line 15978) — Open (or re-anchor) the Join Workbench. D-01 modeless; single reusable instance.
    - Method `open_anchor_in_puzzle` (Line 16020) — Public: add a fragment to the Fragment Puzzle canvas (Join Workbench path). SC#5.
    - Method `open_anchors_in_puzzle` (Line 16024) — Public: add multiple fragments to the Fragment Puzzle canvas.
    - Method `open_anchor_as_join` (Line 16038) — Public: open JoinsDialog with anchor as Fragment A; scholar enters B freely.
    - Method `_main_window_floor` (Line 16081) — The main window's minimum size: 800x520, but never more than the
    - Method `showEvent` (Line 16095)
    - Method `resizeEvent` (Line 16122)
    - Method `_open_settings_dialog` (Line 16128) — Open the settings dialog.
    - Method `apply_settings` (Line 16147) — OK path for the Settings dialog (DESK-01 thin named API / SP-4 boundary).
    - Method `cancel_settings` (Line 16156) — Cancel path for the Settings dialog (DESK-01 thin named API / SP-4).
    - Method `_on_language_combo_changed` (Line 16164) — Handle language combo box change — close settings dialog first to
    - Method `_citation_lang` (Line 16172) — The reader's language, in the form the shared credit module wants.
    - Method `_credit_version_info` (Line 16182) — Translate a version-combo item into the shared module's `version_info`.
    - Method `_browse_page_citation` (Line 16293) — How to cite the manuscript page on the Browse tab, or None.
    - Method `_sync_browse_cite_button` (Line 16377) — Enable "Cite this page" exactly when there is a page worth citing.
    - Method `_browse_web_url` (Line 16406) — The genizahsearch.com address of the Browse page on screen, or None.
    - Method `_browse_open_on_web` (Line 16413)
    - Method `_browse_copy_web_link` (Line 16420)
    - Method `_software_clause` (Line 16428) — "Dicta Genizah Search Pro V<version>" -- what this app IS.
    - Method `_site_citation_text` (Line 16438) — How to cite the APPLICATION as a whole -- names it, its version, MiDRASH.
    - Method `_citation_stamp` (Line 16451) — Today, ISO, for an "accessed" clause. Stamped when a citation is COPIED.
    - Method `_create_citation_bar` (Line 16456) — The persistent citation bar at the bottom of the main window.
    - Method `_copy_citation_text` (Line 16552)
    - Method `copy_page_citation` (Line 16557) — Cite the manuscript page on screen, crediting whoever transcribed it.
    - Method `copy_site_citation` (Line 16578) — Cite the site as a whole -- Dicta, the address, and MiDRASH.
    - Method `_show_citation_reminder` (Line 16583) — Show a one-time citation reminder dialog on first launch.
    - Method `_maybe_show_first_run_prompt` (Line 16616) — Gate for the one-time first-run consent dialog.
    - Method `_maybe_show_telemetry_reask` (Line 16660) — Startup gate for the non-modal telemetry re-ask bar. Never blocks.
    - Method `on_telemetry_reask_enable` (Line 16680) — User clicked Enable on the re-ask bar — the sole implicit opt-in path.
    - Method `on_telemetry_reask_learn_more` (Line 16695) — Open the full bilingual privacy disclosure (same as first-run Learn more).
    - Method `on_telemetry_reask_never` (Line 16703) — User clicked Don't ask again — persist a hard, permanent opt-out.
    - Method `on_telemetry_reask_dismissed` (Line 16712) — User dismissed the bar with ✕ — ignored this time (count already recorded).
    - Method `open_help_center` (Line 16720) — Open the bundled Help.html at an anchor, in one window beside the program (settings_dialogs.show_help, 2026-12-08); HelpDialog shows a translated notice with the website's Help link if it cannot be loaded (the old built-in help texts were removed 2026-10-18).
    - Method `_sanitize_filename` (Line 16770)
    - Method `_get_default_save_folder` (Line 16775) — Get the default folder for saving reports. Checks last used location first.
    - Method `_get_unique_filepath` (Line 16816) — If file exists, add (1), (2), etc. until we find a unique name.
    - Method `_save_last_folder` (Line 16829) — Remember the folder where user saved a file.
    - Method `_default_report_path` (Line 16835)
    - Method `_get_credit_header` (Line 16848)
    - Method `_show_export_saved_dialog` (Line 16869) — EXPUX-01: 'export complete' dialog with Open File / Open Folder.
    - Method `_get_lab_config_block` (Line 16901)
    - Method `open_search_settings` (Line 16915) — Open the Search Settings dialog for variant configuration.
    - Method `_on_search_mode_changed` (Line 16928) — Show/hide variant controls and swap query/tag input based on selected mode.
    - Method `_on_comp_mode_changed` (Line 16951) — Show/hide variant slider for composition based on selected mode.
    - Method `_on_boundary_mode_changed` (Line 16958) — Update UI based on boundary mode selection.
    - Method `_on_boundary_delimiter_changed` (Line 16983) — Save delimiter setting and update stats when delimiter changes.
    - Method `_update_boundary_stats` (Line 16995) — Update the boundary statistics label based on current text and settings.
    - Method `_open_boundary_advanced_dialog` (Line 17035) — Open dialog for advanced boundary search settings.
    - Method `_set_variant_preset` (Line 17092) — Set variant level from preset button.
    - Method `_get_current_variant_pairs_count` (Line 17116) — Get the current variant pairs count (from preset or slider).
    - Method `_sync_variant_sliders` (Line 17125) — Keep variant sliders synchronized between search and composition tabs.
    - Method `_on_query_text_changed` (Line 17151) — Handle live text changes: detect shortcut prefixes and update variant preview.
    - Method `_update_variant_count_preview` (Line 17174) — Update the variant count label based on current query and slider value.
    - Method `_comp_passage_preference_fields` (Line 17240) — The method and its three policy axes, as the session stores them.
    - Method `_comp_chunk_preference` (Line 17284) — The user's OWN value for a forced chunk control.
    - Method `_start_passage_load` (Line 17310) — Open (and if necessary recover) the letter-level index, off the
    - Method `_on_passage_loaded` (Line 17328)
    - Method `_honour_deferred_comp_method` (Line 17355) — Re-apply a letter-level selection that was demoted for "not built".
    - Method `_maybe_offer_passage_build` (Line 17399) — When letter-level search has no index: the question (`desktop/passage_offer.py::ask`), once per
    - Method `_passage_release_seam` (Line 17474) — Called ON THE WORKER THREAD. Hops to the UI thread, releases
    - Method `_on_passage_release_requested` (Line 17503) — UI thread. The one place `_state` is mutated for a build.
    - Method `_start_passage_build_worker` (Line 17517)
    - Method `_on_passage_build_progress` (Line 17554)
    - Method `_finish_passage_build` (Line 17573)
    - Method `_on_passage_build_finished` (Line 17586)
    - Method `_on_passage_build_cancelled` (Line 17641)
    - Method `_on_passage_build_error` (Line 17647)
    - Method `run_passage_index_build` (Line 17656) — Build the letter-level index from the transcriptions already on
    - Method `_restore_comp_passage_preferences` (Line 17748) — Preference half of Task 8. Restores the method and the three
    - Method `_restored_provenance_is_valid` (Line 17888) — Provenance half of Task 8. True when a saved RESULT snapshot may
    - Method `_passage_snapshot_must_wait` (Line 17910) — True when a saved letter-level result set cannot be judged YET.
    - Method `_display_restored_comp_snapshot` (Line 17926) — Re-display a saved composition result set, re-establishing the
    - Method `_comp_passage_axis` (Line 17965) — The selected value of one policy axis, falling back to its own
    - Method `_comp_axis_label` (Line 17979) — The label the control itself shows for one policy value, so a
    - Method `_comp_export_settings_lines` (Line 17993) — The "Search Settings" block of an exported report.
    - Method `_passage_scan_in_flight` (Line 18046) — True only while a PASSAGE scan is running. Grouping is
    - Method `_passage_batch_in_flight` (Line 18055) — True while a MULTI-WITNESS passage batch is running.
    - Method `_refuse_stop_during_passage_scan` (Line 18069) — The one guarded stop helper. `PassageSearcher` has no mid-search
    - Method `_on_witness_progress` (Line 18106) — "Witness 3/17: Ashkenaz" while a batch runs.
    - Method `_open_add_witness_dialog` (Line 18122) — Paste one witness, or a whole file split on blank lines.
    - Method `_report_witness_additions` (Line 18191) — Say what was refused, and why, in ONE message per reason.
    - Method `_revive_stale_witnesses` (Line 18219)
    - Method `_remove_stale_witnesses` (Line 18225)
    - Method `_search_pending_witnesses` (Line 18230) — Dispatch the pending witnesses through the ordinary search path.
    - Method `_promote_checked_comp` (Line 18252) — Add the checked manuscripts as witnesses and search them.
    - Method `_checked_comp_sys_ids` (Line 18272) — The sys_ids of the CHECKED result rows, in display order.
    - Method `_promote_sys_ids` (Line 18296) — Turn manuscripts into witnesses and search them.
    - Method `_auto_expand_settings` (Line 18360) — ``(rounds, top_k)`` for auto-expand, readable at any time.
    - Method `_run_auto_expand` (Line 18385)
    - Method `_advance_auto_expand` (Line 18395) — One round: promote the best K manuscripts and search them.
    - Method `_stop_auto_expand` (Line 18446)
    - Method `_build_witness_button` (Line 18454) — One button in the letter-level options row; everything else lives
    - Method `_set_witness_panel_visible` (Line 18497) — Letter-level only. Joins the same contract as the policy
    - Method `_accent_amber_pair` (Line 18510) — The (background, text) an amber accent paints, for the CURRENT
    - Method `_witness_button_accent` (Line 18537) — The Witnesses button's accent, built from the LIVE palette.
    - Method `_text_position_accent` (Line 18552) — The Text Position selector's accent, for a non-default position.
    - Method `_update_witness_affordance` (Line 18572) — Point at the Witnesses button once, then never again.
    - Method `_open_witness_dialog` (Line 18599) — The witness list, its actions and auto-expand -- all here.
    - Method `_witness_dialog_is_open` (Line 18752)
    - Method `_refresh_witness_panel` (Line 18756) — Update the button caption, and the dialog too if it is open.
    - Method `_witness_edits_are_locked` (Line 18829) — True while a run owns the witness list.
    - Method `_witness_status_item` (Line 18839)
    - Method `_selected_witness_ids` (Line 18857)
    - Method `_remove_selected_witnesses` (Line 18868)
    - Method `_remove_all_witnesses` (Line 18888) — Clear the list in one action.
    - Method `_rehydrate_witness_texts` (Line 18910) — Re-fetch the text of restored MANUSCRIPT witnesses, before dispatch.
    - Method `_load_witness_files` (Line 18982) — Add witnesses from one or more files on disk.
    - Method `_after_witness_removal` (Line 19038) — Shared tail for every removal: re-fuse, redraw, persist, and say
    - Method `_witness_notify` (Line 19084) — One message, shown wherever the user is looking.
    - Method `_retry_failed_witnesses` (Line 19099) — Re-queue every failed witness.
    - Method `_apply_comp_witness_cell` (Line 19117) — "{n} of {m} witnesses" on a manuscript row, tooltipped with which.
    - Method `_comp_witness_total` (Line 19143) — How many witnesses produced the rows CURRENTLY on screen.
    - Method `_comp_witness_state` (Line 19151) — The window's `WitnessSet`, created on first use.
    - Method `_comp_seed_text` (Line 19164) — What is in the box RIGHT NOW.
    - Method `_comp_has_witnesses` (Line 19174)
    - Method `_comp_witness_roster` (Line 19177) — `[(witness_id, label)]` in fusion order, the seed first.
    - Method `_comp_witness_dispatch_list` (Line 19189) — `[(witness_id, label, text)]` for the witnesses to SEARCH now.
    - Method `_comp_witness_cache_key` (Line 19216) — Everything a cached witness row depends on, as one comparable value.
    - Method `_comp_witness_prior_rows` (Line 19241) — The rows of witnesses searched in an EARLIER round.
    - Method `_absorb_witness_result` (Line 19251) — Fold a finished batch's per-witness rows back into the WitnessSet.
    - Method `_clear_passage_dropped_warning` (Line 19284)
    - Method `_show_passage_dropped_warning` (Line 19290) — `dropped_text_lookup_failures` counts rows the searcher matched
    - Method `_composition_tab_is_current` (Line 19324) — Whether the user can actually SEE the composition tab right now.
    - Method `_announcement_allowed` (Line 19349) — Whether this announcement may still be shown, decided ONCE per
    - Method `_mark_announcement_seen` (Line 19371) — Record that it has now been shown. Idempotent within a launch --
    - Method `_retire_announcement` (Line 19384) — The user has USED the feature, so stop pointing at it -- now, not
    - Method `_apply_default_comp_method` (Line 19421) — Letter-level search is the DEFAULT once an index exists.
    - Method `_comp_method` (Line 19468) — The selected method, defaulting to chunk. Reads the widget so a
    - Method `_passage_disabled_reason_now` (Line 19476) — The ONE choke point (Task 4). Gathers the live state the pure
    - Method `_passage_reason_text` (Line 19507) — Reason KEY -> translated sentence. The pure function returns keys
    - Method `_show_passage_reason` (Line 19531) — Persistent inline label, never a modal: this fires on silent
    - Method `_set_boundary_row_visible` (Line 19548) — Show or hide the whole paragraph row. Letter-level search has no
    - Method `_set_passage_options_visible` (Line 19572)
    - Method `_apply_passage_mode_ui` (Line 19583) — Force-set and disable the chunk knobs a letter-level search does
    - Method `_refresh_comp_method_enabled` (Line 19694) — Never a blind setEnabled(True): the combo is frozen for the whole
    - Method `_revert_comp_method_to_chunk` (Line 19707) — Snap the selection back without re-entering this handler.
    - Method `_on_comp_method_changed` (Line 19720)
    - Method `_revalidate_comp_method` (Line 19761) — Re-run the gate after something else changed (scope, Lab, build
    - Method `update_lab_ui_state` (Line 19778) — Disable standard controls when Lab Mode is active.
    - Method `on_deep_scan_toggled_search` (Line 19804)
    - Method `on_deep_scan_toggled_comp` (Line 19810)
    - Method `on_lab_mode_toggled_search` (Line 19816)
    - Method `on_lab_mode_toggled_comp` (Line 19832)
    - Method `_open_domain_filter_dialog` (Line 19852) — Open the domain filter dialog for post-search dynamic filtering.
    - Method `_update_domain_filter_label` (Line 19874) — Update the domain filter label badge to show exclusion state.
    - Method `_domain_display_name` (Line 19889) — Get display name for a domain (Hebrew if UI is Hebrew, else English).
    - Method `_apply_domain_exclusions` (Line 19899) — Apply domain exclusions through the one results visibility pass.
    - Method `_open_measurement_filter_dialog` (Line 19913) — Open a dialog to filter results by physical measurements.
    - Method `_open_pre_search_filter_dialog` (Line 20010) — Open the pre-search filter dialog.
    - Method `_update_filter_chip_bar` (Line 20026) — Update both search and composition chip bars to reflect active filters.
    - Method `_add_filter_chip` (Line 20148) — Add a removable chip button to the filter chip bar layout.
    - Method `_remove_filter` (Line 20162) — Remove a single filter and recompute restrict_sys_ids.
    - Method `_on_filter_recompute_finished` (Line 20197) — Handle recomputed filter set after chip removal.
    - Method `_on_restore_filter_finished` (Line 20210) — Handle filter recompute after session/history restore.
    - Method `_exclude_word_search_result` (Line 20225) — Exclude a manuscript -- every row of it -- from the search results.
    - Method `_on_domain_enrichment_loaded` (Line 20245) — Handle async domain enrichment results from DomainEnrichmentWorker.
    - Method `_navigate_to_search_with_domain` (Line 20306) — Navigate to search tab with domain context (exclusions cleared).
    - Method `_collect_comp_domain_data` (Line 20315) — Collect domain data for composition results.
    - Method `_open_comp_domain_filter_dialog` (Line 20400) — Open the domain filter dialog for composition results.
    - Method `_update_comp_domain_filter_label` (Line 20429) — Update the composition domain filter label.
    - Method `_apply_comp_domain_exclusions` (Line 20444) — Apply domain exclusions by hiding/showing composition tree items.
    - Method `_open_query_builder` (Line 20454) — Open the tabular query builder dialog.
    - Method `_on_corpus_scope_changed` (Line 20484) — Phase 95 smoke-fix (item 2): persist the corpus scope selection via session JSON.
    - Method `_search_run_corpus` (Line 20493) — The corpus scope of the run that just finished -- recorded by
    - Method `_set_local_scope_strip_visible` (Line 20504)
    - Method `_local_scope_strip_colors` (Line 20512) — Light orange, bright enough to read as a notice and not as
    - Method `_style_local_scope_strip` (Line 20521) — Apply the theme's colours. Same lightness probe the rest of the
    - Method `_update_local_scope_strip` (Line 20544) — Show the hint only for a LOCAL-scope run that COMPLETED and found
    - Method `_search_genizah_instead` (Line 20557) — One click: scope -> Genizah, same query, run again. Goes through
    - Method `_on_comp_corpus_scope_changed` (Line 20569) — Phase 110 (COMP-LOC-01): persist the composition corpus scope. Mirrors
    - Method `_deliver_unless_discarded` (Line 20586) — Pass a search worker's signal to `slot` unless New discarded its run.
    - Method `_discardable` (Line 20602) — `slot` for a worker signal, bound to the New generation current
    - Method `_drain_previous_worker` (Line 20608) — Refuse to rebind a worker slot while the old worker is still alive.
    - Method `toggle_search` (Line 20644)
    - Method `start_search` (Line 20653)
    - Method `_emit_search_telemetry` (Line 20840) — Emit desktop_search_executed for a regular search run (Phase 114 USAGE-03).
    - Method `_on_perf_signal` (Line 20876) — UI-thread slot for all four search thread perf_signal emissions (Phase 115 PERF-01).
    - Method `_pause_worker_for` (Line 20907) — The live worker a pause context is tracking, or None.
    - Method `_apply_pause_state` (Line 20913) — Single owner of every Pause/Resume widget mutation.
    - Method `_pause_elapsed_str` (Line 20967)
    - Method `_paint_pause_status` (Line 20971) — Write the paused/pausing wording onto whichever surface owns this run.
    - Method `_on_pause_clicked` (Line 20988) — Pause <-> Resume. The click owns 'pausing'/'running'; only an accepted
    - Method `_on_pause_ack` (Line 21036) — Queued acknowledgement from a worker that has actually parked.
    - Method `_on_search_phase` (Line 21051) — A search entered a new phase whose progress is not comparable to the last.
    - Method `stop_search` (Line 21072)
    - Method `reset_ui` (Line 21089)
    - Method `_update_search_elapsed` (Line 21106) — Tick every 1s to keep elapsed time updating during search.
    - Method `on_error` (Line 21122)
    - Method `_reset_search` (Line 21124) — Clear all search state and start fresh.
    - Method `_on_search_progress` (Line 21241)
    - Method `render_asterisks_to_html` (Line 21252)
    - Method `check_scroll_load` (Line 21257)
    - Method `_install_load_more_button` (Line 21265) — The Search tab's "Load more results" button. Returns the layout
    - Method `_results_rows_fit` (Line 21296) — True when the visible rows fit in the results table as it is
    - Method `_load_more_remaining` (Line 21321) — How many results "Load more results" reaches, or 0 when it must
    - Method `_all_terms_view_active` (Line 21337) — True while "Only results with all terms" narrows the table.
    - Method `_update_load_more_button` (Line 21349) — Show "Load more results" exactly when _load_more_remaining says
    - Method `_on_load_more_clicked` (Line 21362)
    - Method `load_next_batch` (Line 21368)
    - Method `_notify_search_complete` (Line 21572) — Flash taskbar icon if app is not focused when search completes.
    - Method `on_search_finished` (Line 21609)
    - Method `_replay_refinement_chain` (Line 21800) — D-13: Re-execute chain to rebuild restrict sets. Shows 'Re-evaluating...' feedback.
    - Method `_replay_for_restore` (Line 21818) — Replay the refinement chain during session restore, OFF the UI thread.
    - Method `_on_replay_for_restore_finished` (Line 21842) — Apply the restrict set rebuilt by the off-thread chain replay.
    - Method `_on_replay_for_restore_error` (Line 21852) — Replay failed -- clear the chain rather than leave stale state.
    - Method `_search_status_or_blank` (Line 21862) — What the replay leaves in the status label once it is done: the
    - Method `_enter_refine_mode` (Line 21871) — D-02, D-03: Activate refine mode on desktop search bar.
    - Method `_exit_refine_mode` (Line 21914) — D-02a: Cancel refine mode without search.
    - Method `_update_refinement_strip` (Line 21920) — D-04, D-05, D-06, D-07, D-10: Rebuild breadcrumb chip widgets.
    - Method `_remove_refinement_step` (Line 22004) — D-12: Remove chip at index and all subsequent, re-execute with feedback.
    - Method `_toggle_all_terms_filter` (Line 22012) — Toggle 'Only results with all terms' post-filter and re-render results.
    - Method `_apply_all_terms_filter_and_rerender` (Line 22018) — Re-render results table applying the all-terms filter.
    - Method `_clear_refinement_chain` (Line 22049) — D-11: Remove entire chain, return to unrestricted search.
    - Method `_update_search_within_btn` (Line 22065) — D-01: Show/hide search within button based on result availability.
    - Method `_undo_zero_result_refine` (Line 22078) — D-14a: Recover from zero-result refinement -- replay chain to restore previous results.
    - Method `_launch_enrichment_workers` (Line 22092) — Launch domain, PGP badge, printed badge, and measurement enrichment workers.
    - Method `_open_results_filter_dialog` (Line 22167)
    - Method `_update_results_filter_indicators` (Line 22212)
    - Method `_results_filter_text_for_row` (Line 22216)
    - Method `_apply_local_filter` (Line 22232) — Apply LOCAL three-state filter per D-10 / D-10 P1.
    - Method `_apply_local_optout_filter` (Line 22257) — Phase 96 D-F1: drop LOCAL hits whose canonical filepath is in
    - Method `_reapply_filters_for_optout_change` (Line 22297) — Phase 96 D-F1: re-run both cascade joinpoints after the user
    - Method `_local_filter_state_index` (Line 22322) — Return the index of ``value`` in ``states``, or 0 if unknown.
    - Method `_text_position_from_index` (Line 22335) — Map a combo index to its text-position option, or None if out of range.
    - Method `_toggle_local_filter_search` (Line 22345) — Cycle the LOCAL filter state for the Search surface (D-10 / D-39).
    - Method `_toggle_local_filter_composition` (Line 22354) — Cycle the LOCAL filter state for the Composition surface (D-10 / D-39).
    - Method `_toggle_local_filter_parallels` (Line 22363) — Cycle the LOCAL filter state for the Parallels surface (D-10 / D-39).
    - Method `_update_local_filter_btn_search` (Line 22372) — Update label on the Search surface LOCAL filter button.
    - Method `_update_local_filter_btn_composition` (Line 22384) — Update label on the Composition surface LOCAL filter button.
    - Method `_update_local_filter_btn_parallels` (Line 22396) — Update label on the Parallels surface LOCAL filter button.
    - Method `_update_local_filter_visibility_search` (Line 22408) — Show/hide the Search LOCAL filter button based on LOCAL hits presence.
    - Method `_update_local_filter_visibility_comp` (Line 22420) — Show/hide the Composition LOCAL filter button based on LOCAL hits presence.
    - Method `_update_local_filter_visibility_parallels` (Line 22428) — Show/hide the Parallels LOCAL filter button based on LOCAL hits presence.
    - Method `_show_local_filter_chip` (Line 22436) — Show or hide the no-op chip for the given surface.
    - Method `_row_is_excluded` (Line 22449) — Is this results row's manuscript excluded on the Search surface?
    - Method `_search_excluded_note` (Line 22461) — ' (N excluded)' for the rows the last visibility pass hid by
    - Method `_search_status_summary` (Line 22467) — The Search results status line, from the table as it is now.
    - Method `_with_search_summary` (Line 22491) — `message`, followed by the results summary when any row is hidden,
    - Method `_apply_results_table_filters` (Line 22504) — Recompute the visibility of every Search results row.
    - Method `_result_page_num` (Line 22670) — The 1-based page a results row is showing, or None.
    - Method `_pgp_url_for_row` (Line 22691) — The PGP url THIS row should open.
    - Method `_make_pgp_badge_item` (Line 22721) — Build the PGP cell for one row, as a link when the url is known.
    - Method `_write_pgp_badge_cell` (Line 22752) — Write (or clear) the PGP cell of one results row.
    - Method `_pgp_url_for_cell` (Line 22757) — The PGP url a results row links to, or None when it is not a link.
    - Method `_on_results_cell_clicked` (Line 22762) — A single click on a linked PGP badge opens the PGP document page.
    - Method `_on_results_double_clicked` (Line 22775) — Double-click opens the result -- except on a linked PGP badge.
    - Method `_on_pgp_badges_loaded` (Line 22788) — Handle PGP badge worker results - update the PGP + scholarly-transcription
    - Method `_on_printed_badges_loaded` (Line 22813) — Handle Printed badge worker results - update Printed column for all rows.
    - Method `_on_pgp_tags_loaded` (Line 22829) — Handle PGP tags worker results - populate tag dropdown with categorized Hebrew translations.
    - Method `_emit_pgp_tag_search_telemetry` (Line 22851) — Emit desktop_search_executed for a PGP-tags search run (Phase 114 USAGE-03).
    - Method `_execute_tag_search` (Line 22895) — Execute a search by PGP tag from the dropdown.
    - Method `_on_tag_search_results` (Line 22944) — Handle tag search results - display in results table.
    - Method `_search_by_pgp_tag` (Line 23076) — Entry point for searching by PGP tag (from browse/result dialog links).
    - Method `_open_comp_filter_dialog` (Line 23090)
    - Method `_update_comp_filter_indicators` (Line 23128)
    - Method `_comp_ms_display` (Line 23142) — Display fields of a composition manuscript/part row: shelfmark, library
    - Method `_comp_shelf_cells` (Line 23183) — The Shelfmark cell text of a manuscript/part row and of each of its page
    - Method `_comp_shelf_cells_uncached` (Line 23201)
    - Method `_comp_ms_sys_id` (Line 23235)
    - Method `_comp_filter_population` (Line 23241) — Every composition item the tree can show, drawn or not.
    - Method `_comp_filter_state` (Line 23248) — The current tree filters, frozen, plus the host lookups the rule needs.
    - Method `_apply_comp_tree_filters` (Line 23353) — Hide/show composition tree rows by the shared rule (comp_view_filter).
    - Method `_comp_filter_summary` (Line 23409) — One line naming the active result-list filters, for the Manuscript Viewer.
    - Method `_comp_data_matches_filters` (Line 23444)
    - Method `_text_matches_filter` (Line 23486)
    - Method `start_metadata_loading` (Line 23496)
    - Method `on_meta_progress` (Line 23554)
    - Method `on_meta_finished` (Line 23594)
    - Method `_format_metadata_status` (Line 23607)
    - Method `_create_action_button` (Line 23615)
    - Method `_is_item_in_non_recent_list` (Line 23632)
    - Method `_set_add_to_list_button_label` (Line 23639)
    - Method `_update_browse_add_to_list_button` (Line 23644)
    - Method `_update_search_row_list_indicator` (Line 23654)
    - Method `_update_search_action_stars` (Line 23676)
    - Method `on_table_cell_entered` (Line 23682)
    - Method `on_lists_table_cell_entered` (Line 23707)
    - Method `eventFilter` (Line 23723)
    - Method `_collect_sorted_results` (Line 23817)
    - Method `_extract_fl_id` (Line 23833)
    - Method `show_full_text` (Line 23863)
    - Method `show_full_text_for_result` (Line 23884)
    - Method `open_result_in_browse_from_table` (Line 23913)
    - Method `on_search_select_all_toggled` (Line 23929) — Handle Select All checkbox toggle (skips hidden/excluded rows).
    - Method `on_search_result_item_changed` (Line 23942) — Handle individual checkbox changes in search results.
    - Method `_update_search_export_label` (Line 23974)
    - Method `search_add_selected_to_list` (Line 23995) — Add selected search results to a list.
    - Method `search_add_row_to_list` (Line 24022) — Add a single search result row to a list.
    - Method `_collect_selected_comp_pages` (Line 24038)
    - Method `comp_add_selected_to_list` (Line 24069) — Add selected composition results to a list.
    - Method `open_result_in_browse` (Line 24094)
    - Method `_lookup_local_filepath` (Line 24177) — Phase 95 D-28 — look up the canonical filepath for a LOCAL sys_id.
    - Method `_prime_local_filepath_cache` (Line 24202) — v7.16 BUG-6: batch-load canonical filepaths for all LOCAL hits in
    - Method `_get_local_pages_for_sys_id` (Line 24224) — Return sorted [(p_num, text), ...] for all indexed pages of a LOCAL sys_id.
    - Method `_get_local_full_text_for_sys_id` (Line 24271) — Category 3: aggregate all pages of a LOCAL sys_id into a single text.
    - Method `_open_local_browse` (Line 24296) — Phase 95 D-27 + Phase 96 NEW-2 view-mode dispatch.
    - Method `_render_view_all_batch` (Line 24503) — Phase 97 U-04 — re-render the accumulated page list via apply_line_numbered_text.
    - Method `_append_next_view_all_batch` (Line 24542) — Phase 97 U-04 — schedule the next 50-page batch via QTimer.singleShot(0, ...).
    - Method `_on_browse_open_file_clicked` (Line 24560) — Phase 95 D-28 — launch OS default app for the current LOCAL file.
    - Method `_on_browse_open_file_location_clicked` (Line 24571) — v7.16: reveal the current LOCAL file in the OS file manager.
    - Method `_is_browsing_local` (Line 24583) — Return True when the Browse panel currently shows a LOCAL file.
    - Method `_browse_prev_next` (Line 24594) — Unified prev/next handler for Browse panel.
    - Method `_show_local_browse_controls` (Line 24605) — Phase 96 NEW-2: update Browse-panel controls for LOCAL vs Genizah mode.
    - Method `_open_local_browse_page` (Line 24638) — Phase 96 NEW-2: render ONE LOCAL page at a time in the Browse panel.
    - Method `_on_local_browse_nav` (Line 24829) — Phase 96 NEW-2: prev/next click handler for LOCAL Browse nav.
    - Method `_toggle_local_browse_view_mode` (Line 24866) — Phase 96 NEW-2: flip View-All ↔ Per-Page and re-render.
    - Method `send_result_to_composition` (Line 24891)
    - Method `_sanitize_for_excel` (Line 24923) — Cleans text to prevent Excel XML corruption.
    - Method `_add_docx_highlighted_runs` (Line 24930)
    - Method `_set_paragraph_rtl` (Line 24941)
    - Method `_set_table_rtl` (Line 24954)
    - Method `_set_table_width_pct` (Line 24964)
    - Method `export_results` (Line 24975) — Export results handling specific formats directly.
    - Method `export_comp_report` (Line 25402)
    - Method `open_filter_dialog` (Line 26467)
    - Method `_get_filter_text` (Line 26506) — Get combined filter text from enabled sources.
    - Method `_update_list_filter_cache` (Line 26514) — Cache the set of system IDs for the currently selected lists to optimize filtering.
    - Method `open_list_filter_dialog` (Line 26535)
    - Method `toggle_list_filter` (Line 26553)
    - Method `load_comp_file` (Line 26572)
    - Method `_excl_get` (Line 26603) — One field of one surface's exclusion list.
    - Method `_excl_set` (Line 26607)
    - Method `_clear_exclusions` (Line 26610) — Empty ONE surface's exclusion list, leaving the other alone.
    - Method `_comp_snapshot_has_own_exclusions` (Line 26619) — Does this composition snapshot carry its OWN exclusion list?
    - Method `open_exclude_dialog` (Line 26634) — Edit ONE surface's exclusion list.
    - Method `set_excluded_entries` (Line 26672) — Replace one surface's exclusion list from newline-separated text.
    - Method `_normalize_shelfmark` (Line 26701) — Normalize shelfmarks using the canonical function from genizah_core.
    - Method `_rerender_with_exclusions` (Line 26705) — Re-apply the Search tab's Exclude Manuscripts list to the table.
    - Method `_update_exclusion_display` (Line 26719) — Update ONE surface's exclusion status label (D-07 breakdown).
    - Method `_remove_exclusion_source` (Line 26752) — Remove a single exclusion source by source_id (D-06 per-source clear).
    - Method `_ensure_shelf_map` (Line 26763) — Build a mapping from normalized shelfmark to sys_id for quick lookups.
    - Method `_get_meta_for_header` (Line 26785) — Return (sys_id, p_num, shelfmark, title) preferring metadata bank for shelfmarks.
    - Method `_comp_item_is_local` (Line 26803) — Phase 110 UAT (Issue 1): True iff a composition item is a LOCAL hit.
    - Method `_comp_local_display_fields` (Line 26829) — Phase 110 UAT (Issue 1): compute (shelfmark, library_display) for a
    - Method `_prime_comp_local_filepath_cache` (Line 26861) — Phase 110 UAT (Issue 1): batch-prime _local_filepath_cache for the
    - Method `_item_matches_exclusion` (Line 26898)
    - Method `_apply_manual_exclusions` (Line 26927)
    - Method `toggle_composition` (Line 26953)
    - Method `cancel_composition` (Line 27003) — Cancel composition search gracefully (called by Escape shortcut).
    - Method `reset_comp_ui` (Line 27018)
    - Method `_reset_is_pending` (Line 27030) — True while a New pressed during the CURRENT composition run's
    - Method `_retry_pending_reset` (Line 27042) — Poll until the cancelled witness batch has actually finished, then
    - Method `_reset_composition` (Line 27074) — Clear all composition search state and start fresh.
    - Method `_emit_comp_search_telemetry` (Line 27256) — Emit desktop_search_executed for a composition search run (Phase 114 USAGE-03).
    - Method `run_composition` (Line 27294) — Main entry point for Composition Search.
    - Method `on_comp_display_mode_changed` (Line 27652)
    - Method `run_recursive_composition` (Line 27671)
    - Method `on_comp_status_update` (Line 27715)
    - Method `on_comp_progress` (Line 27720)
    - Method `on_comp_error` (Line 27750) — Handle errors during composition search.
    - Method `on_comp_scan_finished` (Line 27771)
    - Method `start_grouping` (Line 27958)
    - Method `on_grouping_error` (Line 28001)
    - Method `on_comp_finished` (Line 28014)
    - Method `_collect_comp_items` (Line 28056)
    - Method `_comp_sort_mode_for_column` (Line 28074)
    - Method `_configure_comp_tree_header` (Line 28083) — Configure the LIVE composition header.
    - Method `on_comp_header_clicked` (Line 28128)
    - Method `_current_comp_sort_mode` (Line 28159) — The sort mode, validated.
    - Method `_get_comp_item_meta` (Line 28171)
    - Method `_comp_sort_key` (Line 28189)
    - Method `_sort_comp_items` (Line 28216)
    - Method `_build_comp_preview_label` (Line 28221)
    - Method `_set_comp_tree_text` (Line 28227)
    - Method `_format_score_with_boundary` (Line 28231) — Format score string with boundary indicator if applicable.
    - Method `_get_boundary_tooltip` (Line 28242) — Get tooltip text for boundary match indicator.
    - Method `_process_snippet_queue` (Line 28252)
    - Method `_update_comp_tree_tooltip` (Line 28273)
    - Method `_refresh_comp_tree_tooltips` (Line 28300)
    - Method `_apply_comp_node_previews` (Line 28312)
    - Method `_clear_comp_node_previews` (Line 28327)
    - Method `_set_comp_node_previews` (Line 28333)
    - Method `_comp_preview_source_text` (Line 28359) — The source-context text exactly as the tree previews it (hits wrapped in
    - Method `display_comp_results` (Line 28377)
    - Method `_get_filter_reason` (Line 28857) — Get human-readable filter reason for a composition result item.
    - Method `_make_node_checkable` (Line 28882) — Make a tree node checkable.
    - Method `_apply_comp_printed_badge` (Line 28887) — Set dedicated Printed column on composition tree node if manuscript is printed material.
    - Method `_add_manuscript_node` (Line 28896) — Add a manuscript/part node to the tree. Used for lazy/batched loading.
    - Method `_comp_flat_marker_map` (Line 29024) — Rows the flat view must mark: {id(item): (item, kind, reason)}.
    - Method `_comp_flat_root_label` (Line 29039) — 'All Results (N)', plus how many of them are filtered or excluded.
    - Method `_apply_comp_flat_marker` (Line 29053) — Mark a flat-view row that belongs to the Filtered or Excluded group.
    - Method `_add_single_node_to_tree` (Line 29070) — Dedicated helper to add one row to the tree.
    - Method `_start_batched_tree_load` (Line 29130) — Start loading items into tree in batches to prevent UI freeze.
    - Method `_batch_parent_is_alive` (Line 29149) — False once Qt has deleted the parent item under us.
    - Method `_finish_batched_tree_load` (Line 29159) — Release the queue and hand the tree back to the user.
    - Method `_process_tree_batch` (Line 29168) — Process one batch of items and schedule next batch.
    - Method `_trigger_lazy_metadata_fetch` (Line 29209) — Starts background fetching for items that are currently displayed but missing data.
    - Method `on_comp_tree_item_changed` (Line 29223)
    - Method `on_comp_header_toggled` (Line 29254) — Toggle all root items in the composition tree.
    - Method `_set_check_state_recursive` (Line 29269)
    - Method `_update_comp_export_label` (Line 29275)
    - Method `_collect_checked_comp_items_struct` (Line 29284) — Collect checked items maintaining the structure (Main, Appendix, etc.)
    - Method `on_comp_tree_item_expanded` (Line 29427)
    - Method `on_comp_tree_item_collapsed` (Line 29460)
    - Method `_sync_parent_check_state` (Line 29464)
    - Method `_collect_checked_comp_page_uids` (Line 29482)
    - Method `_collect_all_comp_page_uids` (Line 29512)
    - Method `_update_recursive_button_state` (Line 29541)
    - Method `_has_comp_results` (Line 29557)
    - Method `show_comp_detail` (Line 29564)
    - Method `_refresh_comp_tree_metadata` (Line 29654)
    - Method `_fmt_item_legacy` (Line 29678)
    - Method `_format_comp_entry` (Line 29698)
    - Method `_fetch_metadata_with_dialog` (Line 29714)
    - Method `_resolve_meta_labels` (Line 29770)
    - Method `_update_part_state_for_sid` (Line 29783) — Refresh Part context (Neubauer) for the given system ID.
    - Method `browse_load` (Line 29797)
    - Method `_browse_load_part` (Line 29970) — Load a Codicological Part (Neubauer) for browsing.
    - Method `browse_navigate` (Line 30107)
    - Method `browse_render_page` (Line 30154)
    - Method `browse_open_catalog` (Line 30526)
    - Method `browse_open_pgp` (Line 30531) — Open the current manuscript's Princeton Geniza Project page.
    - Method `_update_browse_pgp_button` (Line 30536) — Show the browse PGP button only while a PGP url is actually known.
    - Method `_browse_open_external_link` (Line 30548)
    - Method `_on_browse_thumb_resolved` (Line 30555)
    - Method `start_browse_download` (Line 30561)
    - Method `on_browse_img_loaded` (Line 30577)
    - Method `on_browse_img_failed` (Line 30587)
    - Method `cancel_browse_image_thread` (Line 30591)
    - Method `_cleanup_browse_inflight` (Line 30606) — Remove finished browse thread from in-flight list.
    - Method `fetch_browse_thumbnail` (Line 30614)
    - Method `check_updates_auto` (Line 30634) — Run update checker silently at startup.
    - Method `check_updates_manual` (Line 30645) — Run update checker with UI feedback.
    - Method `on_update_result` (Line 30655)
    - Method `on_update_error` (Line 30688)
    - Method `_on_sidecar_updates` — Offer the research-data update and run it (`desktop/data_update.py::offer_data_update`; the run is `self._data_update`, stopped by `closeEvent` through `shutdown()`).
    - Method `on_update_dismissed` (Line 30772) — Save dismissed version to config.
    - Method `on_whats_new_dismissed` (Line 30776) — Save that user has seen What's New for this version.
    - Method `show_whats_new_dialog` (Line 30780) — Show detailed What's New dialog.
    - Method `start_in_app_update` (Line 30787) — Start the in-app update process with progress dialog.
    - Method `run_indexing` (Line 30800)
    - Method `on_index_progress` (Line 30851)
    - Method `on_index_finished` (Line 30856)
    - Method `on_index_error` (Line 30862)
    - Method `_on_history_menu_hovered` (Line 30889) — Highlight the active QWidgetAction container on hover/keyboard navigation.
    - Method `_show_search_history_menu` (Line 30905) — Show the search history dropdown below the query input.
    - Method `_show_comp_history_menu` (Line 30913) — Show the composition history dropdown below the title input.
    - Method `_refresh_search_history` (Line 30920) — Rebuild the search history menu with per-item delete buttons.
    - Method `_refresh_comp_history` (Line 30934) — Rebuild the composition history menu with per-item delete buttons.
    - Method `_build_filter_summary` (Line 30949) — Build a compact filter summary string like [כולל: תנ״ך, תוספתא. 1000-1300].
    - Method `_history_query_with_witnesses` (Line 31014) — The witness count on a history line, rendered NOW.
    - Method `_add_history_menu_item` (Line 31049) — Add a single history entry to a menu with a delete button.
    - Method `_on_history_item_clicked` (Line 31110) — Restore state when a history menu item is clicked.
    - Method `_delete_history_item` (Line 31122) — Delete a single history entry and refresh the menu.
    - Method `_restore_regular_search_from_state` (Line 31137) — Apply a history entry and re-run the regular search.
    - Method `_restore_comp_search_from_state` (Line 31211) — Apply a history entry and re-run the composition search.
    - Method `_add_regular_search_to_history` (Line 31305) — Save the current regular search to history.
    - Method `_add_comp_search_to_history` (Line 31343) — Save the current composition search to history.
    - Method `_clear_search_history` (Line 31422) — Clear all entries for a search type after confirmation.
    - Method `_apply_persistent_session_preferences` (Line 31441) — Apply lightweight preferences that must survive even when full
    - Method `_save_session` (Line 31550) — Save current search state to disk for session persistence.
    - Method `_schedule_session_save` (Line 31719) — Schedule a debounced session save (500ms).
    - Method `_restore_session_then_lists_sync` (Line 31727) — Startup: restore the session (its questions are modal, so they are
    - Method `_start_restored_lists_sync` (Line 31736) — A sign-in restored from the last session syncs as an explicit one does:
    - Method `_restore_session` (Line 31752) — Restore search state from saved session on startup.
    - Method `_passage_workers_busy` (Line 32212)
    - Method `_defer_close_for_passage` (Line 32227) — Returns True when the close was deferred. Uses a QTimer to
    - Method `_retry_pending_close` (Line 32256)
    - Method `closeEvent` (Line 32266)
    - Method `_add_single_comp_node` (Line 32417) — Adds a node to the composition tree with parent/child logic.
    - Method `_on_comp_item_expanded` (Line 32512)
    - Method `_on_comp_item_collapsed` (Line 32517)
    - Method `_comp_viewer_entry` (Line 32545) — One Manuscript Viewer entry for a hit page, tagged with its category.
    - Method `on_comp_item_double_clicked` (Line 32580) — Open the Manuscript Viewer on the clicked result, with the WHOLE result list
    - Method `navigate_manuscript` (Line 32632) — Navigate to prev/next manuscript by file order, crossing Part boundaries.
    - Method `_update_part_image_for_folio` (Line 32696) — Update image viewer to show the current folio's images within a Part.
- **Function** `resource_path` (Line 32743) — Get absolute path to resource, works for dev and for PyInstaller

## genizah_core.py

- **Class** `SafeRotatingFileHandler` (Line 15) — A RotatingFileHandler that handles Windows file locking gracefully.
    - Method `doRollover` (Line 21)
- **Function** `construct_mosseri_cudl_label` (Line 143) — Convert a Mosseri shelfmark variant to a CUDL manifest label.
- **Function** `encode_word_shmidman` (Line 185) — Encode a single word by selecting its two rarest Hebrew characters.
- **Function** `text_to_fingerprint` (Line 204) — Convert free text into a fingerprint representation.
- **Function** `parse_boundaries` (Line 219) — Find word indices where boundaries occur.
- **Function** `chunk_crosses_boundary` (Line 256) — Check if a chunk spans any boundary with words on BOTH sides.
- **Function** `get_crossed_boundaries` (Line 279) — Get the set of boundary indices that a chunk crosses.
- **Function** `calculate_boundary_quality` (Line 298) — Calculate boundary match quality as average of match strengths.
- **Function** `calculate_final_score_with_boost` (Line 313) — Calculate final score with boundary boost.
- **Function** `get_boundary_stats` (Line 350) — Get pre-search statistics about boundaries; `lab=False` counts words as the standard engine reads them (a maqaf separates two), `lab=True` as Lab Mode does. The search and both previews (web `update_boundary_stats`, desktop `_update_boundary_stats`) pass the same value.
- **Function** `get_volume_pages` (Line 410) — Filter browse_map pages to a specific IE's pages only.
- **Function** `get_volumes_for_sys_id` (Line 423) — Get volume information for a sys_id from ie_volume_map.
- **Function** `resolve_volume_suffix` (Line 434) — Map an IE identifier to its IIIF manifest suffix for a given sys_id.
- **Function** `configure_logger` (Line 467) — Configure a rotating file logger for the app (quiet for users, verbose for devs). Before the start gate, with `Config.DATA_LOCATION_STATE` not `ok`: `<base>\startup.log` (`_startup_log_handler`), or no file if the base folder cannot be written; `configure_lab_logger` then gets a `NullHandler`.
- **Function** `get_logger` (Line 490)
- **Function** `send_app_packages_to_log` (Line 512) — Desktop only (called by `genizah_app.py` at startup): gives the `desktop` and `shared` package loggers the `genizah` logger's own handlers at INFO, so modules logging through `logging.getLogger(__name__)` reach `genizah.log`. The web app never calls it.
- **Function** `configure_lab_logger` (Line 498) — Configure a separate logger for Lab Mode operations.
- **Function** `load_language` (Line 539) — Load language preference. Returns 'en' or 'he'. Reads `lang.pkl` only when `Config.data_may_be_opened()`; otherwise Setup's language, nothing saved.
- **Function** `save_language` (Line 549) — Save language preference.
- **Function** `load_app_config` (Line 558) — Load general app configuration.
- **Function** `save_app_config` (Line 569) — Update general app configuration with new keys.
- **Function** `tr` (Line 583) — Translate text if current language is Hebrew.
- **Function** `calculate_smart_weights` (Line 627) — Analyzes corpus to generate HTR-aware letter frequency weights.

## desktop/supabase_corrections_client.py

- **Function** `client_options` (Line 335) — Options for one new Supabase client of the desktop's: HTTP/1.1, one httpx client for every part, each part's own timeout (GS-78).
- **Function** `_sanitize_ilike_pattern` (Line 73) — Sanitize a user string for interpolation into a PostgREST `.ilike` pattern.
- **Class** `User` (Line 96) — User data class
- **Class** `Correction` (Line 111) — Correction data class
- **Class** `Comment` (Line 136) — Comment data class
- **Class** `Discovery` (Line 156) — Discovery/Question data class
- **Class** `FragmentJoin` (Line 185) — Fragment join data class
- **Class** `JoinedFragmentDetail` (Line 202) — A fragment in the connected component with relationship info
- **Class** `ConnectedFragments` (Line 213) — Connected fragments response
- **Class** `DiscoveryResponse` (Line 225) — Response to a discovery
- **Class** `FeedItem` (Line 237) — Activity feed item
- **Function** `_map_join_type` (Line 275) — Map UI join type value to DB CHECK constraint value.
- **Class** `SupabaseCorrectionsClient` (Line 283) — Supabase-based client for corrections, comments, discoveries, and joins.
    - Method `__init__` (Line 291) — Initialize the Supabase corrections client.
    - Method `_get_client` (Line 314) — Get or create Supabase client.
    - Method `_load_credentials` (Line 331) — Load saved Supabase session from disk.
    - Method `_save_credentials` (Line 368) — Save Supabase session to disk.
    - Method `save_login_credentials` (Line 407) — Save login credentials securely using keyring.
    - Method `get_saved_login_credentials` (Line 440) — Get saved login credentials.
    - Method `clear_saved_login_credentials` (Line 472) — Clear saved login credentials.
    - Method `_load_cache` (Line 498) — Load cached community data from disk.
    - Method `_save_cache` (Line 511) — Save community data cache to disk.
    - Method `get_cached_data` (Line 519) — Get cached data if available.
    - Method `set_cached_data` (Line 524) — Set cache data and save to disk.
    - Method `clear_cache` (Line 529) — Clear the community data cache.
    - Method `is_server_available` (Line 538) — Check if Supabase is reachable.
    - Method `reset_offline_status` (Line 566) — Reset offline status to force a fresh connectivity check.
    - Method `is_logged_in` (Line 573) — Check if user is logged in.
    - Method `login` (Line 584) — Login with email and password.
    - Method `register` (Line 624) — Register a new user.
    - Method `logout` (Line 677) — Log out and forget the saved session.
    - Method `_forget_saved_session` (Line 706)
    - Method `_revoke_session` (Line 714)
    - Method `request_password_reset` (Line 720) — Request a password reset email.
    - Method `_load_user_profile` (Line 746) — Load user profile from Supabase.
    - Method `get_current_user` (Line 781) — Get current logged-in user.
    - Method `create_correction` (Line 803) — Create a new correction.
    - Method `get_correction` (Line 866) — Get a specific correction.
    - Method `get_corrections_for_document` (Line 882) — Get all corrections for a document.
    - Method `get_my_corrections` (Line 930) — Get current user's corrections.
    - Method `get_all_corrections` (Line 980) — Get all corrections.
    - Method `vote_correction` (Line 1042) — Vote on a correction (+1 or -1).
    - Method `_parse_correction` (Line 1071) — Parse correction data into Correction object.
    - Method `create_comment` (Line 1092) — Create a new comment.
    - Method `get_document_comments` (Line 1140) — Get comments for a document.
    - Method `get_comments_for_document` (Line 1167) — Alias for get_document_comments.
    - Method `get_my_comments` (Line 1171) — Get current user's comments.
    - Method `_parse_comment` (Line 1191) — Parse comment data into Comment object.
    - Method `create_discovery` (Line 1209) — Create a new discovery/question.
    - Method `get_discovery` (Line 1253) — Get a single discovery.
    - Method `get_discoveries` (Line 1279) — Get list of discoveries.
    - Method `vote_discovery` (Line 1335) — Vote on a discovery ('up', 'down', or 'none').
    - Method `_parse_discovery` (Line 1370) — Parse discovery data into Discovery object.
    - Method `create_join` (Line 1398) — Create a join between two fragments.
    - Method `get_connected_fragments` (Line 1439) — Get all fragments connected to the given shelfmark.
    - Method `get_connected_fragments_quick` (Line 1505) — Get connected fragments with a short timeout.
    - Method `get_connected_fragments_by_id` (Line 1509) — Get all fragments connected to the given document_id.
    - Method `search_joins` (Line 1550) — Search joins by shelfmark pattern or filters. Returns (joins, total).
    - Method `get_my_joins` (Line 1587) — Get current user's joins. Returns (joins, total).
    - Method `_parse_join` (Line 1623) — Parse join data into FragmentJoin object.
    - Method `_resolve_join_authors` (Line 1639) — Batch-resolve user_ids to full names via profiles table.
    - Method `publish_puzzle_join` (Line 1672) — Publish a puzzle join document to community.
    - Method `unpublish_puzzle_join` (Line 1691) — Unpublish a puzzle join.
    - Method `check_is_published` (Line 1703) — Check if a join document is currently published.
    - Method `get_published_puzzle_joins` (Line 1715) — Get published puzzle joins for feed display.
    - Method `get_published_joins_for_fragment` (Line 1727) — Get published puzzle joins containing a specific fragment.
    - Method `fork_puzzle_join` (Line 1739) — Fork a published puzzle join to local workspace.
    - Method `get_feed` (Line 1755) — Get activity feed - combines discoveries, corrections, comments, joins.
    - Method `get_correction_stats` (Line 1835) — Get correction statistics.
    - Method `get_discovery_stats` (Line 1852) — Get discovery statistics matching web stat card keys.
    - Method `submit_correction` (Line 1881) — Submit a draft correction for review.
    - Method `get_all_comments` (Line 1896) — Get all public comments.
    - Method `update_discovery` (Line 1915) — Update a discovery.
    - Method `delete_discovery` (Line 1947) — Delete (hide) a discovery.
    - Method `add_discovery_response` (Line 1959) — Add a response to a discovery (as a comment).
    - Method `get_discovery_responses` (Line 1970) — Get responses for a discovery.
    - Method `mark_discovery_answered` (Line 1975) — Mark a question as answered.
    - Method `get_pending_corrections` (Line 1988) — Get pending corrections for review.
    - Method `review_correction` (Line 1992) — Review a correction.
    - Method `get_document_stats` (Line 2026) — Get statistics for a document.
    - Method `get_corrected_text` (Line 2043) — Apply all approved corrections to document text.
    - Method `get_page_versions` (Line 2049) — Fetch all versions for a document page.
    - Method `get_version_content` (Line 2054) — Fetch content for a specific version.
    - Method `record_document_view` (Line 2058) — Record a document view for statistics.
    - Method `get_leaderboard` (Line 2062) — Get top users by reputation.
    - Method `get_join_by_id` (Line 2085) — Get a specific join by ID.
    - Method `delete_join` (Line 2101) — Delete a join.
    - Method `update_join` (Line 2113) — Update a join's metadata.
    - Method `react_to_comment` (Line 2139) — Add/toggle reaction to a comment.
    - Method `pin_discovery` (Line 2144) — Pin or unpin a discovery.
    - Method `hide_discovery` (Line 2156) — Hide a discovery.
    - Method `unhide_discovery` (Line 2160) — Unhide a discovery.
- **Function** `get_supabase_corrections_client` (Line 2180) — Get or create the Supabase corrections client singleton.

## desktop/gui_threads.py

- **Function** `_keep_until_finished` (Line 25) — Hold ``worker`` until its QThread has finished, then let it go.
- **Function** `_retire_worker` (Line 62) — Stop listening to a replaced worker and keep it until its QThread has finished.
- **Function** `_prevent_sleep` (Line 88) — Prevent OS sleep while search is running (Windows only).
- **Function** `_allow_sleep` (Line 99) — Re-allow OS sleep after search completes (Windows only).
- **Class** `IndexerThread` (Line 108) — Build or refresh the index without blocking the UI.
    - Method `__init__` (Line 114)
    - Method `run` (Line 118)
- **Class** `RefinementReplayThread` (Line 125) — Replay a refinement chain off the UI thread to rebuild restrict sets.
    - Method `__init__` (Line 139)
    - Method `run` (Line 145)
- **Class** `PausableSearchMixin` (Line 155) — Cancel + pause plumbing shared by the four desktop search workers.
    - Method `_init_pause_support` (Line 170)
    - Method `pause` (Line 185)
    - Method `resume` (Line 188)
    - Method `is_pause_pending` (Line 191)
    - Method `request_cancel` (Line 194) — The one stop entry point: set the flag AND un-park, atomically.
    - Method `requestInterruption` (Line 205) — Route Qt's own interruption request into request_cancel().
    - Method `_emit_pause_ack` (Line 217)
    - Method `_should_abort` (Line 223)
    - Method `_checkpoint` (Line 234) — Cooperative checkpoint: raises to cancel, blocks to pause.
- **Class** `SearchThread` (Line 246) — Execute a search query asynchronously.
    - Method `__init__` (Line 260)
    - Method `run` (Line 270)
- **Class** `LabSearchThread` (Line 314) — Execute a Lab Mode search query.
    - Method `__init__` (Line 326)
    - Method `run` (Line 343)
- **Class** `CompositionThread` (Line 388) — Scan compositions in background to keep UI responsive.
    - Method `__init__` (Line 400)
    - Method `run` (Line 425)
- **Class** `MultiWitnessCompositionThread` (Line 468) — Search N witnesses of one work, one at a time, and rank-fuse them.
    - Method `__init__` (Line 509)
    - Method `_abort_if_generation_moved` (Line 542) — Void the batch if the index was replaced under it.
    - Method `run` (Line 557)
- **Class** `LabCompositionThread` (Line 714) — Execute Lab Composition Search (Broad-to-Narrow).
    - Method `__init__` (Line 726)
    - Method `run` (Line 750)
- **Class** `GroupingThread` (Line 802) — Group composition results while reporting progress to the UI.
    - Method `__init__` (Line 811)
    - Method `run` (Line 818)
- **Class** `ShelfmarkLoaderThread` (Line 851) — Background thread to load metadata.
    - Method `__init__` (Line 861)
    - Method `request_cancel` (Line 866)
    - Method `run` (Line 869)
- **Class** `StartupThread` (Line 893) — Initialize heavy components in the background.
    - Method `run` (Line 898)
- **Class** `EnrichMetadataThread` (Line 913) — Fetch extended metadata (IIIF/MARC) in the background.
    - Method `__init__` (Line 917)
    - Method `run` (Line 923)
- **Class** `VolumeManifestThread` (Line 933) — Lightweight manifest-only fetch for volume switches (no full enrichment).
    - Method `__init__` (Line 937)
    - Method `run` (Line 944)
- **Class** `ExternalResourceThread` (Line 952) — Fetch external IIIF resources (e.g. Cambridge) in background.
    - Method `__init__` (Line 956)
    - Method `run` (Line 961)
- **Function** `few_shot_data_dir` (Line 969) — Absolute path of the repository's ``data/`` directory, which holds the few-shot prompts.
- **Class** `TranslateTextThread` (Line 986) — Translate a single text field via Dicta API in the background.
    - Method `__init__` (Line 991)
    - Method `run` (Line 997)
- **Class** `UpdateCheckerThread` (Line 1015) — Check for updates on GitHub.
    - Method `__init__` (Line 1022)
    - Method `run` (Line 1027)
- **Class** `UpdateDownloaderThread` (Line 1067) — Download update installer from GitHub Releases with progress reporting.
    - Method `__init__` (Line 1073)
    - Method `cancel` (Line 1079) — Request cancellation of the download.
    - Method `run` (Line 1083)
- **Class** `DomainEnrichmentWorker` (Line 1141) — Batch-fetch FJMS domain classifications for search results in background.
    - Method `__init__` (Line 1149)
    - Method `run` (Line 1153)
- **Class** `PGPSourceWorker` (Line 1176) — Fetch PGP edition/translation sources for a fragment in the background.
    - Method `__init__` (Line 1185)
    - Method `run` (Line 1208)
- **Class** `PGPBadgeWorker` (Line 1283) — Batch check badge sets for the results table (SEED-022).
    - Method `__init__` (Line 1308)
    - Method `run` (Line 1312)
- **Class** `PrintedBadgeWorker` (Line 1341) — Batch check which sys_ids have FragmentMaterial=Printed for badge display.
    - Method `__init__` (Line 1345)
    - Method `run` (Line 1349)
- **Class** `PGPTagsWorker` (Line 1363) — Fetch all distinct PGP tags for dropdown population.
    - Method `__init__` (Line 1367)
    - Method `run` (Line 1370)
- **Class** `PGPTagSearchWorker` (Line 1380) — Search for fragments by PGP tag.
    - Method `__init__` (Line 1384)
    - Method `run` (Line 1388)
- **Class** `ReadingDeskWorker` (Line 1398) — Batch load PGP sources for multiple fragments for the reading desk. Its results are `sources_ready` (it was `finished`, which shadowed `QThread.finished`, so `_keep_until_finished` let a worker go when its results were sent, before its thread had ended).
    - Method `__init__` (Line 1407)
    - Method `run` (Line 1411)
- `SidecarUpdateThread` / `SidecarDownloadThread` moved to `desktop/data_update.py` (2026-12-05).
- **Class** `PuzzleImageLoaderThread` (Line 1583) — Load and process a fragment image in the background via PuzzleImageService.
    - Method `__init__` (Line 1588)
    - Method `run` (Line 1598)
- **Class** `ShelfmarkResolveThread` — runs `resolve_system_by_shelfmark` off the UI thread for the Puzzle add box and the Joins dialog's fragment B (a cold first lookup builds the index).
- **Class** `PuzzleMetaLoaderThread` (Line 1615) — Resolve images_nli (with fl_ids) for a sys_id in the background.
    - Method `__init__` (Line 1625)
    - Method `run` (Line 1631)
    - Method `_resolve_oxford_images` (Line 1685) — Try to resolve Oxford part images via shelfmark-based lookup.
- **Class** `FilterCountWorker` (Line 1737) — Background worker to compute manuscript count for pre-search filters.
    - Method `__init__` (Line 1741)
    - Method `run` (Line 1751)

## web/components/blau_panel.py

- **Function** `box_query` / **Constant** `STEM_SELECT_CLASS` — the box and the verb-stem field beside it (where Blau or Friedman is served) make one query: "דלל" and X are "דלל X"; a stem typed in the box wins, and several words stay an expression search whatever the field holds (2026-11-11)
- **Constant** `STEM_HOW` — a stem button pressed, counted as `how: 'stem'`
- A card for a root Friedman or Lane gave (`BlauCard.borrowed`) is drawn with no line naming the source (2026-11-12); a lookup with such cards is counted as `borrowed: n`
- **Constant** `SENSES_SHOWN` — a card's first senses; the rest behind "Show N more senses" (`show_more.render_more`), the site link only for senses beyond `MAX_SENSES` (2026-11-11)
- **Function** `pick_tab` — a new word opens on the first tab with an answer, no tab remembered; `tab` is the tab an action inside the panel came from (a stem button, a gap control, a Lane reading: `on_search(text, tab)`, `on_gap(gap, text, tab)`) (2026-11-11)
- **Constant** `BODY_CLASS`; **Function** `scroll_to_top_js` — the body scrolls for all tabs; choosing a tab puts it back to its top in the browser (`js_handler` on the tab row) (2026-11-11)
- **Function** `_render_source`; **Constant** `SOURCES` / `SOURCE_URLS` / `SOURCE_CLASS` — each tab opens on its dictionary's author and title (Hebrew UI, other UIs), linked to its site; under tabs Friedman's and Lane's section titles are left out (`titled=False`); the full credit stays at the foot (2026-11-16)

## web/components/dictionary_lookup.py

The page side of the dictionary lookup, shared by /browse and the search page's Quick View (2026-11-16).

- **Class** `DictionaryLookup` — one page build's dictionaries: `on` (any served, editor previews included), `served(service)`, the visit's gap and order; the page passes its own services and PostHog capture
    - Method `head` — the click script in the page's head, from the build (a script added later would not run)
    - Method `popover` — the popover with its handlers and request counter, here in the tree; returns a `Popover` (`element`, `hide()`: hides it and makes every lookup in flight stale)
    - Method `mark_pane` — the pane's marks (`PANE_ATTR` while the reader's switch is on, `KEY_PANE_ATTR`, the chip's label); returns the switch's state
    - Method `switch` — the switch, its hint and the "type a word" button for one pane
- Quick View (`search_results.open_advanced_dialog`) makes one popover per dialog in the card beside the scroll area, hides it on every `render_content`, version change and the start of the dialog's close; `blau_lookup.js` stands down for a menu or a dialog that does not hold the panel, uses up the Esc that closes the panel in a dialog, and puts the phone chip beside the panel (`tests/js/blau_lookup_dialog_check.js`)

## web/components/image_resolution.py

Per-library image URLs for Browse, the anchor pane and Compare (`resolve_image_url`, `resolve_external_images`).
- **Function** `preview_url(img_url, width=400)` — the small preview of a library proxy image (every `/api/*_image` route that takes `width`; not `/api/nli_image/<fl>`), or None (2026-11-22)
- **Function** `cached_external_images(sys_id, meta_mgr=None)` / `apply_cached_external_images(page, meta_mgr=None)` — the manuscript's external images when they are already in memory, never enriched (`shared.cudl_identity.cached_external_entry`): Browse's Phase A draws the library's image first, with its credit; Phase B replaces the snapshot whole (2026-11-22)
- **Function** `image_credits(entry, library_code, is_oxford, with_katz=True)` — the image credit and the NLI credit from a manuscript's cache entry: the one rule for both of Browse's draws (#96)

## web/components/show_more.py

The rest of a dictionary card behind one button that draws it in place (2026-11-11: never only on the site or the PDF page).

- **Function** `render_more` — `items` behind "Show N more …"; a click draws them in the button's place; one item is drawn without a button
- **Constant** `MORE_SENSES` / `MORE_QUOTATIONS` / `MORE_CHILDREN` — the approved wording ("הצג N …"); `MORE_CLASS`, `BUTTON_CLASS`
- **Function** `lookup_on` (Line 168) — The visitor's choice (default off: the page never assumes Judeo-Arabic).
- **Function** `set_lookup_on` (Line 173) — The reader's choice; turning it on also marks the switch as no longer new.
- **Function** `switch_is_new` (Line 180) — Is the switch still new to this visitor (highlighted, its label saying so)? Yes until
- **Function** `switch_label` (Line 192) — The switch's label (shown from 640px).
- **Function** `switch_tooltip` (Line 197) — What the switch will do when pressed.
- **Function** `lookup_event` (Line 202) — The ``POSTHOG_LOOKUP`` properties of one answered lookup (never the word).
- **Function** `pick_tab` (Line 209) — The tab a lookup opens on: the one the reader last chose while it has
- **Function** `head_html` (Line 221) — The ``<head>`` line that loads the click script, versioned by its
- **Function** `lookup_word` (Line 233) — The clicked word from the ``blau-lookup`` event's arguments, or ''.
- **Function** `_attr` (Line 255)
- **Function** `_rtl` (Line 259) — A Hebrew-letter text, right-to-left whatever the UI direction.
- **Function** `_gloss_pair` (Line 264) — (text, class) of the glosses to show, the UI language's first.
- **Function** `_render_sense` (Line 272)
- **Function** `_render_card` (Line 295)
- **Function** `_render_examples` (Line 326)
- **Function** `_render_credit` (Line 338) — The credit, as a link to the dictionary site (ruling (a): the credit
- **Function** `_render_box` (Line 351) — The box at the top of the panel: the word shown, editable; Enter or the
- **Function** `_render_blau` (Line 364) — Blau's tab: the disclaimer, the cards and the examples, or what was
- **Function** `_render_lane` (Line 386) — Lane's tab: its section (web/components/lane_panel.py), or its title and,
- **Function** `render_lookup` (Line 395) — Draw the dictionaries' answers for one word into the current container:

## web/components/lane_panel.py

- **Constant** `ENTRIES_SHOWN` / `FULL_ENTRY` / `FULL_CLASS` — a root card's first entries, the rest behind "Show N more entries" (`show_more`); a cut entry's whole text on "Show the full entry"; the site links only beyond `MAX_ENTRIES` (2026-11-11)
- **Function** `_attr` (Line 56)
- **Function** `_arabic` (Line 60)
- **Function** `_render_readings` (Line 64)
- **Function** `_render_entry` (Line 79)
- **Function** `_render_root` (Line 90)
- **Function** `_render_credit` (Line 106) — The Perseus line verbatim (D3; English in both UIs, as Perseus words it), then the
- **Function** `render_lane_empty` (Line 116) — Lane's tab when Lane has no reading for ``word`` (or no word was typed yet): its title,
- **Function** `render_lane` (Line 126) — Draw ``result`` into the current container. Returns False, drawing nothing, when there is

## web/components/toggle_button.py

A button that is on or off (2026-11-18): on is Quasar's primary colour, off carries no Quasar colour and takes
`.q-btn.btn-off` (the theme's secondary text), because Quasar's fixed grey read as disabled on the dark theme.

- **Function** `set_btn_on(btn, on)` — Advanced Options, Search only in..., Filter Results and the Export button,
  the row-density toggle (`web/pages/search.py`) and the criteria panel's sections
- **Constant** `OFF_CLASS` — `btn-off`

## web/components/criteria_panel.py

The "Manuscript features" control (catalogue criteria, docs/plans/CATALOGUE_CRITERIA_PLAN.md §6.3, PR 1b):
on `/catalog-browse` (sidebar card, chips under the button), in "Search only in..." on `/search` and
`/parallels` (chips in the page's chip bar), and in the Joins Lab's "More filters…" dialog with `within`
(the candidates' sys_ids: the total counts among them, D20; values and coverage stay on the corpus).

- **Class** `CriteriaControl(get_criteria, on_apply, fjms, universe, mark, show_chips, on_chips, within)` — the button with
  its badge, the chips (`chips`, `refresh()`, `remove(key)`), and `open()`: the panel (a window over the page, full
  screen under 640 px) with the sections beside their controls, value lists with counts and a filter box, the
  only/all-except toggle, the source choice (D6), ranges with "or: not recorded", per-criterion coverage, the live
  total (`FjmsService.criteria_live_total`) and Clear section / Clear all / Apply. Sidecar reads run in `run.io_bound`.
- **Function** `active_criteria_count` — the badge.
- **Function** `unsupported_criteria` / `drop_unsupported` — the criteria a 5.0.0 file is KNOWN not to answer (rule 9):
  disabled in the panel, dropped (with a notice) from a saved session or an address.
- Related, in `web/components/filter_panel.py`: `restore_saved_criteria` (every restore path), `retire_old_saved_filters`
  (R2), `load_history_labels_then` (the history menus read Hebrew value labels from the cache only and load missing
  ones off the event loop, then redraw once).

## web/components/shelf_pick.py

"Pick from the shelf" for the web pages that name one manuscript (shelf tree picker PRs 5-6): `shelf_pick_button(on_pick=None, *, on_open=None, start=None, host=None, memory=None, ...)` opens `web/components/shelfmark_tree_picker.py::open_shelf_picker` and hands the host's handler `{sys_id, shelfmark, placement_id}`; built only while `web/shelfmark_tree_assets.py::shelf_tree_service()` answers (absent with the file missing, nothing opened if the tree closed since); `on_open()` returns the handler for one opening (the Puzzle binds it to its canvas, the Reading Desk to its desk); the next opening starts at the last pick (`memory` keeps it across a host's redraws); only a corpus `sys_id` reaches a handler (`corpus_selection`), and nothing does once the tab is gone. `browse_url_for_pick` / `is_placement_id`: `/browse?sys_id=..&place=..` (Browse shows the manuscript at that place and keeps a place other than its first in the address). `multi=True` (plan §10.13) opens the picker's multiple-choice mode for a `purpose` (`reading_desk`, `puzzle`, `lists`); the handler is the host's `on_confirm(entries, label)`, answering the ids it took (the rest stay chosen, `web/shelf_selection_store.py`); `lists_mgr` (or a callable) offers Save as a list, `hint` names the button. `confirm_label` is also the single choice's button (DX21: a click selects, the button picks): "Open" where the pick opens the manuscript (the header, the home page; Browse's own picker too), "Load Anchor", "Add shelfmark", "Add shelfmark reference", "Select" at the other hosts; `add_to=True` (the header and the home page) adds Add to List and Add to Puzzle beside it (DX22). Browse's picker limits a tick by the choice alone (`browse.py::_choice_limit`: 30 manuscripts, 1,000 pages, nothing the desk holds counted); the desk's room is applied when "Open them in the Reading Desk" is pressed (`_desk_add_chosen`). Single-choice hosts: Joins Lab anchor (`load_anchor`), the home page (Browse at the pick); Share a Discovery's linked document (create and edit dialogs, into their `select_document`) and its additional shelfmarks (an entry that keeps the manuscript id until its text is edited), `web/pages/discoveries.py`; the comment's shelfmark reference (`web/components/comment_dialog.py::insert_shelfmark_mention`, the same insertion as Recent Activity and My Lists; never submits). Browse (`browse.py::open_shelf_picker_at`): one shelf button; its picker's switch "Open more than one" (DX16, off at every opening) turns the same dialog into the multiple choice where it is, purpose `reading_desk`, confirm "Open them in the Reading Desk" (`_browse_open_chosen`: a desk open or a manuscript shown, through `_desk_add_chosen`; nothing shown, the first ticked opens in Browse and the others begin a desk with it, one alone just opens); the lookup row's second button is gone. Multiple-choice hosts: a new join (`joins_panel.show_add_join_form`, purpose `join`, DX15: a join may hold many fragments): one is fragment B through `choose_fragment` (which the recent, list and visual-similarity rows also call), several are each joined to this fragment in one insert (`supabase_client.create_fragment_joins`: all made or none), the fragment itself and repeats left out, more than `JOIN_SHELF_MAX` = 30 takes none; the Reading Desk, from its toolbar and from Browse's switch (`browse.py::_desk_add_chosen`: each through `_add_sys_id_to_reading_desk`, loaded off the loop by `_desk_entry` with a loading notice, what fits `_desk_limit()` -- `shared/shelfmark_tree_limits.py`, 30 manuscripts and 1,000 pages with what the desk holds (`_desk_base_ids`: its manuscripts, or the one shown that a new desk begins with), pages from `web/services.py::page_count` through `desk_pages_function` -- taken with `limit.take`, the rest left ticked and the limit named, one already there taken, a desk started with the manuscript shown, none without one); the Fragment Puzzle (`_add_fragment_by_sys_id`, which answers the key it sent, up to 30 on the canvas (`_puzzle_limit`, the canvas's fragments counted), taken once `puzzle-add-result` says the image drew or after `PUZZLE_CONFIRM_WAIT`); the Lists page's "Add from the shelf" (`lists.py::_shelf_add_to_list`: into the list shown, not the recent list, what it holds already taken and not inserted twice, read whole by `UserListsManager.sys_ids_in_list` / `supabase_client.get_list_item_sys_ids` (paged, None on a failed read), at most `LIST_ADD_MAX` = 2,000 in one `add_items` through `run_lists_write`). Every multiple-choice host passes `limit=` (a `SelectionLimit`, or a callable answering one at the click): the picker refuses a tick past it (owner, 2026-11-21); an exclusion has none. The header has a shelf button beside the go-to box on every page (`web/main.py::render_header_center`, testid `header-shelf-pick`, inside `.header-search-field`), opening Browse at the pick. The header's and the home page's pickers are Browse's (`switch_label`, `on_several`, `several_label`): "Open more than one" in the same dialog, purpose `reading_desk` (the choice Browse's picker keeps), each tick limited as in Browse (`web/reading_desk_handoff.py::choice_limit`), and "Open them in the Reading Desk" hands the ticked ones to Browse (`open_in_reading_desk`). Tests: `tests/render_smoke/test_shelf_pick_hosts_render_smoke.py`, `tests/render_smoke/test_shelf_pick_discovery_comment_hosts.py`, `tests/render_smoke/test_shelf_pick_multi_hosts_render_smoke.py`, `tests/test_lists_add_from_shelf.py`.
## web/components/shelfmark_picker.py

- **Function** `open_shelfmark_picker(container, items, on_pick, query)` — "Select Manuscript" dialog for a shelfmark naming several records (reading desk, Joins Lab load box, Fragment Puzzle); entered in an explicit container; close = cancel.
- **Function** `items_from_manuscripts` / `items_from_options` — plain picker items from `ManuscriptInfo` rows / resolver options.

## web/components/translate_button.py

- **Function** `_get_few_shot_prompt` (Line 29)
- **Function** `detect_language` (Line 71)
- **Function** `translate_text` (Line 97)
- **Function** `create_translate_button` (Line 146)
- **Function** `create_translatable_text` (Line 227)

## web/components/notes_display.py

- **Function** `render_content_with_mentions` (Line 30)
- **Function** `fetch_document_comments` (Line 170)
- **Function** `create_notes_panel` (Line 223)
- **Function** `create_comment_card` (Line 277)
- **Function** `create_reply_item` (Line 327)
- **Function** `create_notes_button` (Line 355)

## web/components/visual_similarity_dialog.py

- **Function** `_normalize_view` (Line 51) — 'grid' for the thumbnail view; anything else is the list (the default).
- **Function** `_normalize_thumb_size` (Line 56) — 's', 'm' or 'l'; anything else is Small (the default, the size before).
- **Function** `_domain_label` (Line 61) — The suggestion's domain as the visitor reads it: Hebrew in the Hebrew UI.
- **Function** `_library_ok` / `_domain_ok` (Line 76) — one suggestion against the Library / Domain filter (a chosen parent domain takes its branch).
- **Function** `_passes_filters` (Line 86) — Whether a suggestion passes the Library and Domain filters, each showing only its chosen values or hiding them.
- **Function** `_facet_options` (Line 92) — The Library and Domain options with counts (each counting what the other filter keeps) and the domains' depths.
- **Function** `_wire_facet_filter` (Line 114) — A Library or Domain select: its values filter at once, shown only or hidden as the Show only | Hide switch at the top of its open list says; `refilter(key)` recounts the other select.
- **Function** `_suggestion_thumbnail_url` (Line 105) — Low-resolution first-image URL for a suggestion's thumbnail card.
- **Function** `_pick_preview_image_url` (Line 121) — Choose the same best-effort preview source family as the browse page.
- **Function** `_resolve_preview_image_url_sync` (Line 156) — Populate browse metadata on demand, then pick the preview image URL.
- **Function** `_fetch_original_info` (Line 184) — Fetch image URL and text snippet for the original manuscript.
- **Function** `_fetch_preview_image_url` (Line 224) — Resolve the best preview image URL without blocking the UI event loop.
- **Function** `_fetch_suggestion_text` (Line 232) — Fetch text snippet for a suggestion manuscript.
- **Function** `show_visual_similarity_dialog` (Line 250) — Show visual similarity suggestions dialog for a manuscript.
- **Function** `_render_suggestion_row` (Line 608) — Render a single suggestion row with expandable detail section.
- **Function** `_render_suggestion_actions` (Line 785) — Render the Browse / Puzzle / List / Join buttons for one suggestion.
- **Function** `_render_suggestion_card` (Line 855) — Render one suggestion as a thumbnail card (the grid view).

## web/components/candidate_grid.py

- **Function** `_placeholder_style` (Line 79) — The no-image box of a card thumbnail *height_px* tall.
- **Function** `normalize_card_size` (Line 100) — 's', 'm' or 'l'; anything else is Medium (the default, the size before).
- **Function** `paginate` (Line 109) — Paginate a list of candidates.
- **Function** `_paginate` (Line 139) — Internal alias for paginate() using the module-level _PAGE_SIZE.
- **Function** `is_size_mismatch` (Line 148) — Return True if candidate width differs from anchor width by more than threshold×.
- **Class** `TriageState` (Line 184) — In-memory triage state keyed by sys_id.
    - Method `__init__` (Line 196)
    - Method `set` (Line 202) — Set verdict for a sys_id. Raises ValueError for invalid verdicts.
    - Method `set_bulk` (Line 210) — Set the same verdict for multiple sys_ids. Raises ValueError for invalid verdicts.
    - Method `get` (Line 219) — Return the verdict for sys_id, or None if not triaged.
    - Method `reset` (Line 223) — Clear all triage verdicts (called on re-anchor / new search).
    - Method `__len__` (Line 227)
    - Method `__contains__` (Line 230)
- **Function** `make_triage_state` (Line 234) — Factory for a fresh in-memory triage state object (D-11).
- **Function** `compute_filtered` (Line 245) — Apply filter_state predicates to all_candidates and return the filtered list. `criteria_matched`: the manuscripts the Manuscript features keep (None = none chosen or not known: nothing filtered by them); `catalogue_ok=False`: the filters that read the enrichment stand down.
- **Function** `_filter_parts` (Line 293) — compute_filtered's filters as three predicates: Library, Domain, the rest (the features among the rest).
- **Function** `candidate_domain_label` (Line 350) — The candidate's domain as the visitor reads it ('' when it has none).
- **Function** `facet_options` (Line 356) — The toolbar's Library and Domain options, each [(value, label, count, depth)], counting what the other filters keep.
- **Function** `more_filters_count` (Line 371) — How many of the "More filters…" dialog's filters are on.
- **Function** `get_table_columns` (Line 380) — Return the 8-column table column definitions (D-10, CND-03).
- **Function** `get_table_config` (Line 398) — Return table configuration dict (used by tests to assert multi-select etc.).
- **Function** `_make_table_rows` (Line 410) — Build row dicts for the ui.table from a candidate list.
- **Function** `build_thumbnail_url` (Line 484) — Derive a proxy thumbnail URL for a candidate.
- **Function** `build_browse_url` (Line 549) — Build the /browse deep-link URL for a candidate.
- **Function** `_truncate_title` (Line 560) — Truncate a title to max_chars and append '...' if needed.
- **Function** `cap_candidates` (Line 569) — Decide how many candidate cards to render (WebSocket-safety cap).
- **Function** `_make_restyle_fn` (Line 599) — Return a render-scoped restyle callable that operates on ``card_refs``.
- **Function** `_create_candidate_card` (Line 676) — Render a single candidate card (Phase 119 D-09/D-11/D-07, Phase 120 D-07/ACT-01).
- **Function** `open_filter_dialog` (Line 1061) — Open the "More filters…" dialog (D-14, CND-06): the Manuscript features button (`CriteriaControl(within=...)`, mark `joins-criteria`), size mismatch, triage, text. Material, size and "Has dimensions data" are features (owner, 2026-11-02).
- **Function** `create_candidate_table` (Line 1152) — Render the multi-select sortable table view of candidates (D-10, CND-03).
- **Function** `nest_options` (Line 1354) — Show a select's options as a tree: an `option` slot indents each by its depth (the value is its index); also the Visual Similarity window's Domain.
- **Function** `_facet_select` (Line 1372) — One toolbar filter, Library or Domain: several values, each with its count. Each opens with a Show only | Hide switch (`libraries_mode` / `domains_mode`); Domain is nested.
- **Function** `candidates_toolbar` (Line 1492) — The row above the cards or the table: the count, then Library, Domain, Sort and More filters…; under it the notices (features still checking, or not applied).
- **Function** `create_candidate_grid` (Line 1510) — Render a paginated candidate grid with triage, 👁 badge, and Compare hook.

## web/main.py

- **Function** `_inject_font_display_swap` (Line 36) — middleware injecting `font-display: swap` into NiceGUI fonts.css
- **Function** `page_meta` (Line 128) — per-route SEO metadata (title, description, canonical, OG/Twitter)
- **Function** `_resolve_ui_language` (Line 222) — detect UI language from storage/cookie
- **Function** `create_layout` (Line 240) — shared page layout (header, sidebar, footer)
- `create_layout`'s `render_header_center` — the header's go-to box on every page, `/` and `/search` included (owner, 2026-11-04): `home_query_target` with `catalogue_has_shelfmark` and `catalog_served=catalog_available()` via `run.io_bound` (a sign and a space open /search in its mode, 2026-11-18); placeholder "Search text or go to a shelfmark..."; marks `header-search`, `header-search-toggle`; below 1024px a search button opens it across the bar, client-side `_HEADER_SEARCH_OPEN_JS`/`_CLOSE_JS`, rules `header-search` in common.css. Tests: `tests/render_smoke/test_header_search_render_smoke.py`.
- **Function** `_show_citation_reminder` (Line 635) — periodic citation reminder popup
- **Function** `apply_theme_immediately` (Line 689) — inject dark/light theme CSS
- **Function** `_safe_user_storage_get` (Line 821) — safe app.storage.user accessor
- **Function** `set_current_page` (Line 829) — track current page for analytics
- **Function** `dashboard_page` (Line 837) — homepage route
- **Function** `search_page_route` (Line 901) — search page route
- **Function** `parallels_page_route` (Line 935) — parallels page route
- **Function** `browse_page_route` (Line 954) — manuscript browse route; with no `sys_id` and no `shelfmark`, the first of `q`, `query`, `search` is the shelfmark (2026-11-27); points to the plain record from memory only: the Manuscript JSON-LD's `subjectOf`, `headline`, `alternateName`, `<link rel="alternate">` and a `<noscript>` block (`web/browse_head.py`, AI traffic PR 3a); a `shelfmark` that is a system number is taken as one before the head is built; the title names the holding library and the description gives the catalogue's shelfmark, title and library in the page's language (`web/site_head.py`); a system number the catalogue, read to the end, does not have is `noindex`; a `shelfmark` that `MetadataManager.unique_shelfmark_sys_id` names for certain gets that manuscript's head and canonical address (2026-12-05)
- **Function** `catalog_browse_page_route` (Line 1026) — FJMS catalog browse route
- **Function** `lists_page_route` (Line 1070) — user lists route
- **Function** `puzzle_page_route` (Line 1084) — fragment puzzle route
- **Function** `atlas_page_route` — Phase 133 Visual Atlas Preview beta `/atlas` route; gated on `atlas_preview_available()`, clean-hides + `noindex` when unavailable
- **Function** `_negotiate_encoding` — Accept-Encoding q-value negotiation (br/identity/`*`, honoring `q=0`) for the atlas data route; returns `'br' | 'identity' | None` (None → 406)
- **Function** `_register_atlas_data_routes` — registers `/atlas-data/manifest.json` (no-cache + ETag + 304) and `/atlas-data/{asset_name}` (content-hashed, immutable, Brotli) onto the app; both gated on `atlas_preview_available()`
- **Function** `auth_callback_route` (Line 1317) — OAuth callback handler
- **Function** `initialize_engine` (Line 1404) — async startup: load search engine, metadata, variants
- **Function** `_find_free_port` (Line 1465) — dev-mode port auto-discovery

## web/atlas_assets.py

Phase 133 (ATLAS-01) — the SINGLE authoritative asset-state source for the Visual Atlas Preview. Loads the baked binary once at startup from repo-root `atlas_data/` (deliberately OUTSIDE `web/static/`, HIGH-1) and exposes the shared availability predicate + byte accessors the `/atlas` page, nav link, and `/atlas-data/*` routes all consume.

- **Constant** `ATLAS_DATA_DIR` — repo-root `atlas_data/` (outside `STATIC_DIR`)
- **Function** `load_atlas_state` — read manifest + plain `.bin` (required) + `.bin.br` (optional) once at startup; fail-closed (`ready=False`) on any error
- **Function** `atlas_preview_available` — `ATLAS_PREVIEW_ENABLED and state.ready`; the one predicate gating page/nav/data routes (and the 133-05 teaser)
- **Functions** `atlas_bin_name` / `atlas_plain_bytes` / `atlas_br_bytes` / `atlas_manifest_bytes` / `atlas_manifest_etag` — byte + ETag accessors for the data routes

## web/pages/atlas.py

Phase 133 (ATLAS-01) — the Visual Atlas Preview page chrome (shared-shell embedded, Pattern 1).

- **Function** `create_atlas_page` — Beta badge + honesty banner + one-line intro (EN/HE + RTL via `tr`/`is_rtl`), a CLS-reserved fixed-dimension `<canvas>` container, and a documented JS injection point the 133-04 Canvas 2D renderer fills in

## web/pages/findings.py

Phase 136 — the corpus-wide "Computed Identifications" page (`/computed-identifications`).
Partial entry: the filter-state → read paths only, not the whole surface.

- **Filter state lives in per-user `safe_storage`, not the URL** — `_KEY_LOCUS_FROM` /
  `_KEY_LOCUS_TO` and siblings. Consequence: no page state can be reproduced from a link, so
  the citation-range filter cannot be exercised by `curl` and a readiness probe must call the
  service instead
- **Function** `fetch_findings` — the parent read. Passes every filter axis the builder
  accepts, including `locus_from` / `locus_to`, with `divergence=SHOWN`
- **Function** `_child_state` — the child's filter state: the parent's state with `unit`
  pinned to the leaf grain and the group key replaced. Copies *every* axis by contract
- **Function** `_fetch_children` — one grouped row's children, through the same shipped read.
  **The parent/child one-predicate invariant**: whatever axis `fetch_findings` passes, this
  must pass too, or a parent's count and its own child list describe different populations. A
  reader cannot see that kind of wrongness, which is what makes it worse than an error they
  can. `locus_from` / `locus_to` were missing here until 2026-08-20 and are covered by tests
  kept in the private repository.
- **Function** `_facet_request` / `fetch_facets` — the domain → author → work cascade. Never
  passes `work_id` or the locus bounds, so the citation-range predicate is structurally
  inactive in facet counts

## web/framework_patches.py

- **Function** `_validate_session_id` — session id validation: a non-canonical id is replaced with a fresh uuid4 before NiceGUI user storage is looked up (2026-09-25)
- **Class** `_CacheSafeRequestTrackingMiddleware` — skips session work for public assets; otherwise validates the session id, then defers to NiceGUI
- **Function** `_patch_nicegui_esm_handler` (Line 20) — add is_file() guard to ESM route handler (prevents RuntimeError on directory URLs)
- **Function** `_patch_html_lang_attribute` (Line 63) — patch NiceGUI index.html so `<html>` has a `lang`: the page's own language and `dir` as `page_meta` records them on the request (`web/site_head.py`), else `lang="he"` as before; moves a template an earlier boot patched with the old `lang="he"` tag on (2026-12-05)
- **Function** `apply_all_patches` (Line 92) — apply all NiceGUI monkey-patches; call once before ui.run()
- **Function** `_is_session_free_path` — `/mcp` and `/mcp/`: never read, create or reissue a session (not cacheable; 2026-10-09)
- **Function** `_is_crawler_file_path` — `/robots.txt`, `/llms.txt`, `/sitemap.xml`, `/sitemap-static.xml`, `/sitemap-manuscripts-<n>.xml`: no session, so their `Cache-Control` (`web/sitemap_cache.py`) can be honoured (2026-12-05)
- **Function** `versioned_static_cache_control` — a 200 for `/static/...?v=<hex content hash>` is `public, max-age=31536000, immutable`; applied in `web/main.py::_mark_non_document_paths_noindex` (2026-12-05)
- **Function** `_patch_binding_remove` — NiceGUI < 3.15: `binding.remove` drops binding links without walking every property marker in the process, so `element.clear()` no longer slows with each open tab (2026-10-20)
- **Function** `_patch_sessionless_404` — a 404 without a session (stale `/_nicegui/<old version>/...`, missing `/static` on 3.8) gets FastAPI's JSON 404, not NiceGUI's HTML page in a session-less `Client` that broke `prune_user_storage` for 60 s (2026-10-20)
- **Function** `_patch_httpx_ssl_context` — httpx 0.28: the default SSL context is built from the certifi bundle read once (`cadata`), not re-read per client; a signed-in supabase client build went 1.56 s -> 0.17 s locally (2026-10-20)
- **Function** `_patch_expects_arguments_memo` — NiceGUI 3.18: `helpers.expects_arguments` (an `inspect.signature` per call, asked for the Classes/Style/Props change handler of every element built and for every event handler) is remembered per function for bound methods, keyed by `__func__`; plain functions and lambdas pass through so no closure is kept alive. It was 31% of a 1,204-element build on the dev box (2026-10-21)
- **Function** `_patch_handshake_counter` — a transparent wrapper over `nicegui.nicegui._on_handshake` (module global for the implicit path, `sio.on('handshake')` for the explicit one) counting `accepted` / `unknown_client` / `refused_other` with first/last times; `/_internal/memstat` `handshakes`; more than 30 unknown clients in a minute logs one "reload burst" warning (2026-10-21)

## web/translations.py

The web UI language, per visitor (2026-10-20; it was one value per process). Precedence is in the module comment.
- **Function** `get_language` / `tr` / `is_rtl` — `using_language` block, else the page build and the tasks it started, else the page's client (event handlers), else the request (saved choice, else browser), else the process default
- **Function** `set_language` — in a page: that page's language; in another task: that task's; outside any task: the process default
- **Function** `using_language` — override for a block; task-local, so the block may await
- **Function** `in_visitor_language` — wrap a callable for `run.io_bound`, whose threads get no context: it runs in the language read on the loop (2026-10-20; the browse library name and image credit were Hebrew for English visitors)
- **Function** `visitor_language` — the one rule: a saved `ui_language`, else the browser's `Accept-Language` (`web/main.py::_resolve_ui_language`, the Excel export)

## web/pages/puzzle.py (saving a join)

How the web Fragment Puzzle saves (2026-10-20). Checked in a real browser by `scripts/e2e_puzzle_autosave.py` (manual, Playwright) and in the harness by `tests/render_smoke/test_puzzle_autosave_render_smoke.py`.
- **Function** `schedule_auto_save` — called only from edits; debounced 1.5 s, deferred to the end of a load; the task enters `page_client`
- **Function** `_auto_save_now` — writes the open draft; never writes an empty canvas over a non-empty draft
- **Function** `build_fragments_list(stored=)` — a fragment the canvas did not draw keeps the stored draft's copy, else the tab's kept position
- **Function** `load_document(doc_id, restoring=)` — returns True when loaded; writes the loaded canvas into the tab; `restoring` = the tab's own draft, quietly
- **Function** `_restore_tab_canvas` — reopens the tab's draft from its saved copy, else rebuilds the tab's canvas (positions and crops); skipped for `?doc=` unless that cannot be opened
- **Function** `save_state` — every `STATE_SAVE_INTERVAL_S` and at the end of a load: positions and `getCropState()` into the tab

## web/puzzle_js.py

The JavaScript the web Fragment Puzzle sends to its canvas, built from fragment data (2026-12-05). Every string a JSON literal, every number through `float`/`int` (not finite: the canvas's default), every flag `true`/`false`, image addresses through `urlencode`. Tests: `tests/test_puzzle_load_hardening.py`, which also fails a hand-built canvas call in `web/pages/puzzle.py`.
- **Function** `add_fragment_js` / `reload_fragment_js` / `navigate_folio_js` / `fragment_fl_id_js` / `select_fragment_js` / `apply_crop_js` — the canvas calls
- **Function** `puzzle_image_url` / `puzzle_ext_image_url` — `/api/puzzle_image` and `/api/puzzle_ext_image` addresses (ordinary values give the same address as before)
- **Function** `open_browse_js` — Browse for a `sys_id`, in a new tab
- **Function** `js_string` / `js_number` / `js_flag` — the encoders

## shared/puzzle_model.py (reading a stored fragment)

- **Function** `fragment_from_dict(raw, check_ids=True)` — a stored fragment dict as a checked `PuzzleFragment`, ValueError if not: types coerced, numbers finite and bounded, unknown keys ignored; with `check_ids` also `sys_id` (`ANY_SYS_ID_RE`), `fl_id` (`PUZZLE_FL_ID_RE`), `external_provider` (`PUZZLE_EXTERNAL_PROVIDERS`), and an off-list `image_url` dropped
- **Function** `fragments_from_dicts` — the fragments that pass; the others logged and dropped. Published puzzles (`shared/puzzle_publish_service.py::document_from_published_detail`) and `PuzzleDocument.from_json` check ids; rows saved in joins.db (`PuzzleService.load_document`, both apps) do not
- **Function** `shared/puzzle_publish_service.py::openable_published_document` — what `/puzzle?doc=` opens for someone else's puzzle: None when unpublished or no fragment passed

## web/analytics_bot_filter.py

Keeps automated browsers (`navigator.webdriver`, crawler user agents) out of Google Analytics and PostHog; the page itself is served to them unchanged (2026-11-27).
- **Constant** `AUTOMATED_JS` — sets `window.__ghAutomated` once per page; in both tags' head HTML; PostHog's `_phInit` in `web/main.py` returns early on it
- **Constant** `GA_HOSTS` — the host names whose pages load the Google tag (genizahsearch.com, www); a copy of the site on any other host sends Google Analytics nothing (2026-11-30)
- **Function** `ga_head_html` — the Google tag (`GA_MEASUREMENT_ID`), loaded only when not automated and on one of `GA_HOSTS`; is `ANALYTICS_SCRIPT`

## web/browse_head.py

What a `/browse` address may put in the page's head: its `sys_id` and `shelfmark` are the visitor's own text (2026-11-27).
- **Function** `tag_sys_id` — the `sys_id` when all of it is a corpus system number (`fullmatch`), else None; `browse_page_route` then writes the generic tags
- **Function** `json_ld_script` — one `<script type="application/ld+json">` block that no value can close: `json.dumps`, then `<`, `>` and `&` as JSON escapes built from character codes
- **Function** `breadcrumb_data` — Home > Browse > the manuscript, as BreadcrumbList data, its names and addresses in the page's language (`lang=`, 2026-12-06)
- **Function** `manuscript_data` — the Manuscript data; `holdingArchive` only when the library is known; `subjectOf` the plain record page when there is one (`plain_page=`); with the catalogue's record, `headline` (the title) and `alternateName` (the other call numbers)
- **Function** `record_may_exist(meta_mgr, sys_id)` — False only when the catalogue has been read to the end without the manuscript (its record page answers 404); the head and the visible link both withhold the plain page then
- **Constant** `RECORD_PATH` — the plain record page's address (`web/record_page.py::RECORD_PATH`, kept equal by a test, not imported)
- **Function** `plain_page_path(sys_id, shelfmark)` — the plain page for a `/browse` address: a system number's record, else `/manuscript?shelfmark=` (never resolved while the page is built), else None
- **Function** `row_record` — the core facts of a `libraries.csv` row as the record page reads them (`shared/manuscript_record.py::record_from_row`); None without a row (the catalogue may still be loading)
- **Function** `alternate_link` / `noscript_block` — `<link rel="alternate">` to the plain page; the `<noscript>` block with the shelfmark, title and library (only from a row) and the link; every value escaped (AI traffic PR 3a, 2026-11-27)

## web/site_head.py

What a page's first response says before any script runs (2026-12-05): one language per page, a plain block for a reader without scripts, and the home page's structured data. No NiceGUI page code.
- **Function** `set_document_language` — records the page's language and direction on the request; the patched `<html>` tag writes them (`HTML_LANG_ATTR`, `HTML_DIR_ATTR`; `web/framework_patches.py::_PATCHED_HTML_TAG`). `page_meta` (`web/main.py`) calls it, with `og_locale`
- **Function** `record_title` / `record_description` — a manuscript's Browse title (shelfmark and holding library) and description (shelfmark, title, library) in the page's language; catalogue facts only, never its text. Browse writes the same title again once a manuscript is shown (`web/pages/browse.py::_update_browser_url`)
- **Function** `record_library` — the holding library's full name in the page's language (else its code), for that title in both places
- **Function** `distinct_title` — the catalogue title, or '' when it only repeats the shelfmark or another call number
- **Constant** `INFO_PAGES` / **Function** `info_heading`, `info_sentence`, `info_description`, `info_title`, `info_block` — `/`, `/start`, `/about`, `/help`: the visible `<h1>` and the sentence under it, word for word (English UI strings with Hebrew in `shared/genizah_translations.py`; `/start` from its own copy table), the meta description, and the `<noscript>` block with plain links to `MAIN_PAGES`, for clients that run no scripts (a rendering crawler reads the page's own `<h1>` and links; `tests/test_info_pages_in_a_browser.py`)
- **Function** `website_data` / `organization_data` / `dataset_data` — the home page's JSON-LD: WebSite (its address and `inLanguage` the page's version's), Organization (logo: the square icon), and the MiDRASH transcriptions' Dataset (DOI and licence as the home page's "Data Source" gives them; described in the page's language)

## web/language_address.py

A page's language in its address (2026-12-06): `?lang=he` is a page's Hebrew version, the bare address its English one and the `x-default`, so a search engine (which names no language) can reach and index the Hebrew pages. Only `LANGUAGE_PAGES` (`/`, `/start`, `/about`, `/help`, `/browse` and its manuscripts) have one. No NiceGUI page code. Tests: `tests/test_language_address.py`, `tests/render_smoke/test_language_address_render_smoke.py`.
- **Function** `address_language` / `language_param` — `'he'`/`'en'` when the request's address names it, else None; `web/main.py::_resolve_ui_language` and `web/translations.py::_request_language` take it before the visitor's choice and browser
- **Function** `remember_address_language` — the address fills a missing stored `ui_language`, never overwrites one
- **Function** `language_url` — an address in a language: `lang=he` last, or no `lang` for English; the other parameters' text unchanged
- **Function** `alternates_head` / `og_locale_alternate` — the `hreflang` `he`/`en`/`x-default` links and `og:locale:alternate`, written by `page_meta` (`web/main.py`) on a page with a language address that is not noindex; its canonical and `og:url` are its own language's address
- **Function** `sitemap_url` / `urlset_open` / `static_sitemap_xml` — both versions as sitemap entries with `xhtml:link` alternates (`web/sitemap_cache.py::chunk_xml`, `web/api.py::sitemap_static`)
- **Function** `localized_href` — a link to one of `LANGUAGE_PAGES` keeps `?lang=he` from a page reached in Hebrew by its address (the menu's `_nav_row`, `web/site_head.py::info_block`)
- **Function** `keep_language_in_history_js` — for a page reached with `?lang=`: keeps it on every same-site address the page writes with `history.replaceState`/`pushState` (Browse after each manuscript load, Search, Catalog browse), so a reload or a copied address stays in that language; written by `create_layout` (`web/main.py`) only then
- **Function** `switch_language_js` — the header's language switch: after storing the choice, opens the address bar's page at the other language's address
- **Function** `vary_page_language` — `Vary: Accept-Language` on page HTML without `lang` (`web/framework_patches.py::_CacheSafeRequestTrackingMiddleware`)

## web/sitemap_cache.py

The manuscript sitemaps built once per catalogue, and the crawler files' cache headers (2026-12-05).
- **Class** `SitemapIds` — `ids`: the sorted system numbers, kept only once the catalogue has been read to the end (`catalogue_loaded`), [] before; `chunk`: 20,000 manuscripts (their English and Hebrew addresses, 40,000 entries with their alternates; `web/language_address.py`) built once and kept gzip-compressed
- **Function** `chunk_response` — the kept gzip bytes to a client that accepts gzip, the text otherwise; `SITEMAP_CACHE_CONTROL` (a day), `no-store` while the catalogue is read
- **Constant** `ROBOTS_CACHE_CONTROL` — an hour, for `/robots.txt` and `/llms.txt`. No `<lastmod>`: no source records when a manuscript's page changed

## web/record_page.py

The plain record page (AI traffic PR 3a, 2026-11-27): `/manuscript/<sys_id>` and `/manuscript?shelfmark=<text>`, ordinary HTML with no JavaScript, every fact visible text. Registered from `web/api.py::init_api_routes`. Tests: `tests/test_record_page.py`, `tests/test_record_page_limits.py`, `tests/test_record_page_policy.py`, `tests/test_record_readers_strict.py`, `tests/test_record_page_real.py` (local data), `tests/test_record_page_library_files.py`, `tests/test_record_page_oxford_part.py`.
- **Function** `register_record_routes(app, pool=None)` — both routes, `async`; one `capture_api_event` per request (`outcome`, `shelfmark_match`, `record_complete`)
- **Class** `RecordPool` — bounded admission over a small thread pool: a place is given back only when the call really ends (the rule of `shared/browse_service.py`); `call(func, *args, deadline=)` raises `PartUnread('no_place' | 'late')`; `running`
- **Constant** `RECORD_DEADLINE_SECONDS` (1 s, the wait for a place included) / `LOOKUP_DEADLINE_SECONDS` (2 s) / `POOL_PLACES` (11: a record has ten parts, an Oxford one eleven)
- **Function** `read_parts(calls, pool, deadline)` — every part under one deadline; a late, failed or unplaced part is unread ("Could not be read just now")
- **Function** `render_record(record)` — the record's HTML, every value through `esc` (`html.escape`); "The catalogue records give no date of copying." only after a catalogue read that succeeded
- **Function** `_library_link_items(part)` — the holding library's own links (`shared/library_manifests.py`) as items of "Other ways to read this manuscript": one unread line, one per link, or none; then, for a library in `BROWSER_CHECK`, one line saying its site checks for a browser first
- Outcomes: one manuscript redirects (302); several 200; similar shelfmarks or none 404 ("No manuscript has exactly this shelfmark."); catalogue not read to the end 503 + Retry-After; unknown sys_id 404; a lookup that misses its deadline 503 + Retry-After. Every answer `Cache-Control: no-store` and `X-Robots-Tag: noindex, noarchive`
- **Function** `page_label(p_num, volume)` / `page_browse_href(sys_id, page)` — one page of the record's page list as it is labelled ("Page 1, volume IE…") and its Browse address; also used by `web/transcription_page.py`
- **Function** `catalogue_row(sys_id)` / `unknown_manuscript(sys_id)` — the libraries.csv row of a corpus system number, else the 404 page
- Sources: `NLI_CATALOGUE_LINE` under Identification (with the manuscript's Ktiv record, `shared/fragment_details.py::ktiv_url`), `FGP_CATALOGUE_LINE` (`_fgp_line`) in Domains, Catalogue records, Descriptions, Full catalogue texts and Bibliography, `COPIES_NOTE` after the opening paragraph; images "in the National Library of Israel's cross-reference" (2026-11-28)
- **Function** `_nli_links(sys_id, library_code)` — NLI's MARC XML (`NLI_IIIF/marc/bib/<sys_id>`, not for `NO_NLI_MARC_LIBRARIES`: Oxford) and its IIIF manifest (`…/DOCID/PNX_MANUSCRIPTS<sys_id>-<n>/manifest`, one per volume when `genizah_core.get_volumes_for_sys_id` lists several), in the links section. A synthetic number (`shared/synthetic_sys_id.py`, metadata only) gets no NLI line, MARC, manifest or NLI image link
- The page list links each page whose locator `/api/browse` takes to its own page ("its text", PR 3e); `register_record_routes` registers that route too (`web/transcription_page.py::register_page_route`) and the whole text's (`web/manuscript_text_page.py::register_text_route`), which the editions, the page list and the links name
- **Function** `_oxford_part_html(sys_id, shelfmark, part, refs_part)` — "Its part in the Bodleian catalogue", after Identification, for an Oxford record only (2026-11-29): which leaf of which volume the record is, the part that leaf belongs to (name, title, contents, languages, provenance, address), its Neubauer - Cowley number (the catalogue references' `NEUBAUER_COWLEY` rows), and the part's leaves that have a record here, linked; "assigns this leaf to no part" only after a read that succeeded
- **Function** `_catalogue_refs_html(part)` — "Catalogue references": the manuscript's numbers in the printed catalogues, each with its catalogue, the same line once
- **Function** `fragment_html(fragment, sys_id)` — one fragment of a PGP document, linked to its record when the catalogue here has one; the Document section names a join's fragments with it, and so do the text pages
- **Function** `source_note(key, credit)` / `identifiers_line(sys_id)` / `_site(key)` — the credit lines that name and link a source where nothing else on the page does (2026-12-06): a scholarly text's project and site where its own credit gives neither (a translation, an FGP text), the shelfmark and system number's source on the whole text's page, and each source's site (`manuscript_indexing.CREDITS`); also the PGP document's line, the NLI image cross-reference's line, and the links on the FJMS and Bodleian lines, all `class="credit"`
- **Function** `licence_html(credit)` — under a credit of the automatic transcriptions only (`credits_midrash`): "Licence: CC BY 4.0" with its address (`shared/export_utils.py::MIDRASH_LICENCE_NAME`, `MIDRASH_LICENCE_URL`), on the record's page list, the whole text and one page's page (2026-12-05)
- Indexing: `_record_answer` asks `web/manuscript_indexing.py::for_record`, and so does the whole text's page (`for_whole_text`); off by default, every page keeps `noindex` and its canonical to Browse

## web/transcription_page.py

The plain page of one manuscript page, with its texts (AI traffic PR 3e, 2026-11-27; every version since 2026-11-29): `/manuscript/<sys_id>/page/<uid>`, where `<uid>` is the page's locator (`IE…_P…_FL…`), never a page number. Uses the record page's pool, outcomes and HTML helpers; registered by `web/record_page.py::register_record_routes`. Tests: `tests/test_record_page_text.py`, `tests/test_record_page_policy.py`, `tests/test_record_page_real.py` (local data).
- **Function** `register_page_route(app, chosen_pool)` — the `async` route; one `capture_api_event` per request (`endpoint='manuscript'`, `mode='page'`, `outcome`, `record_complete`: the page list and both providers' texts were read)
- The page is the one `GET /api/browse` answers for the locator, by the same code (`shared/browse_service.py::fetch_browse_page`, awaited on the loop); it must carry the locator and the sys_id asked for, else 404
- It shows every text of the page, each with its credit: the scholarly editions and translations the version chooser offers for that page (`shared/page_texts.py::read_page_versions`, one pool call a provider), editions before translations, PGP before FGP, then the automatic transcription. A provider whose texts could not be read is named (`UNREAD_LABELS`); FGP switched off (`fgp_served`: `web/feature_flags.py::web_fgp_enabled`) has no texts
- **Function** `scope_html(sys_id, version, on_page=, several_pages=)` — what a text is the text of when it is not the page's alone: a PGP document made of several fragments names them (`record_page.fragment_html`); "the whole document" / "the whole manuscript" on a manuscript of several pages; "the part of a longer text that is given for this page", with the whole text's link
- **Function** `version_html` / `automatic_html` / `_text_block(element_id, text, text_cap)` — one text: its heading (the credit's, with the source's word for its place: `[recto]`, `[1r]`), its citation rows, its scope, and the text in `<div id="text-pgp-<id>" | "text-fgp-<id>" | "text-automatic" class="text">` inside `<bdi>`, never normalized, cut at `page_text_cap()` (10,000 characters: `web/search_api.py::MAX_BROWSE_TEXT_CAP`, the most the API gives for one request, not its default of 4,000), and saying so when cut
- **Function** `render_page` — (body, number of texts shown): label, shelfmark and the record's link; a list of the page's texts when it has several; previous / next (`rel="prev"` / `rel="next"`) from the record's page list; the whole text's link
- **Function** `manuscript_text_href(sys_id, start=1)` / `pages_reader(sys_id)` / `versions_from(parts)` — shared with `web/manuscript_text_page.py`
- **Function** `addressable(uid)` / `page_href(sys_id, uid)` — whether the route takes a locator (`web/search_api.py::_parse_uid`), and its address
- **Function** `page_image_href(sys_id, uid, *, library, volumes)` — a page's image as Browse asks for it, at the place the locator names (its P number in its volume, `genizah_core.resolve_volume_suffix`): `/api/nli_image_by_sysid/<sys_id>?page=<P-1>[&suffix=<n>]` for `NLI_IMAGE_LIBRARIES` (CUL, JTS, RNL, BL, AIU, NLI: the libraries that route answered on the live site, 2026-11-28), `/api/manchester_image/<sys_id>?page=<P-1>` for a one-volume Manchester manuscript; never `/api/nli_image/<FL>` (NLI renumbers its images). None for Oxford, Mosseri and any other library, a locator the route does not take, a volume whose manifest the map does not tell from another of `volumes`, or an unread page list. The record page's "its image" links use it too
- Outcomes: 200 `page` or `no_text` ("No transcription for this page."); unknown sys_id 404; unknown or malformed locator 404 `no_such_page` with the number of transcribed pages; core read past its deadline 504 `timeout`; catalogue loading 503; a spent counter 429. Limits: one `/api/browse` request for each text shown, on the API's own counters (the browse limiter, then `SEARCH_API_DAILY_LIMIT`): `web/search_api.py::charge_browse` for the first, before anything is read, and `charge_browse_texts` for the others, which returns how many texts are paid for: the page shows that many, in order, and says how many it does not and why (`no_requests_left`), so it never gives a text that sequential API requests would have refused; `SEARCH_API_MODE` does not apply

## web/manuscript_text_page.py

The plain page of a whole manuscript's text (2026-11-29): `/manuscript/<sys_id>/text`. Its texts in one order: the scholarly editions and translations, each once and whole (`shared/page_texts.py::read_manuscript_versions`), then the automatic transcription of each transcribed page. Uses the page's text blocks, credits and limits (`web/transcription_page.py`). Tests: `tests/test_record_page_whole_text.py`, `tests/test_record_page_policy.py`, `tests/test_record_page_real.py` (local data).
- **Function** `register_text_route(app, chosen_pool)` — the `async` route; `mode='text'`
- **Constant** `TEXTS_PER_REQUEST` (50) — `?from=<n>` names the first text shown, counting from 1 over the versions and then the pages (`window`); the page links the texts before and after (`rel="prev"` / `rel="next"`)
- All or nothing: the texts are numbered over every source, so an unread page list, provider or page text is 503 `text_unread` with Retry-After, never a partial page (`TEXT_DEADLINE_SECONDS`, 2 s a read)
- Outcomes: 200 `text` or `no_text`; a number past the end 404 `no_such_text`; anything else that is no number from 1, 400 `bad_request`; unknown sys_id 404; catalogue loading 503; a spent counter 429. Limits: as the page, one `/api/browse` request for each text shown (`window_cost`: a page with no text costs none); where the caller's requests run out the page stops after the last text paid for (`paid_window`), says so, and its "next" address begins at the first text not shown

## web/manuscript_indexing.py

Whether a plain manuscript page may be indexed by search engines (2026-12-05), fail-closed, behind `MANUSCRIPT_INDEXING_ENABLED` (`web/feature_flags.py::manuscript_indexing_mode`: off by default, on, or `withdraw`; `mode()` here). The record (`/manuscript/<sys_id>`) and the whole text (`/manuscript/<sys_id>/text`) call it; one page's own page, the shelfmark lookup and the guessed addresses never do. Tests: `tests/test_manuscript_indexing.py` (a small RFC 9309 matcher reads robots.txt's wildcard), `tests/test_plain_page_credits.py`.
- **Constant** `SOURCES` — every source a plain page can show (`Source(key, name, shown, credit)`), each with its `Credit(name, link, recorded, name_he='', licence='', licence_url='', phrases=(), exclude=False)`: the name the page gives it and the Hebrew interface's, the address its credit links (a prefix), the licence where the repository records one (only `midrash`: CC BY 4.0, with its citation as `phrases`), where the repository names it, and `exclude` (false for all), which keeps every page that shows it noindex while `opened(key)` keeps robots.txt as it was; `allowed(key)` is an entry not excluded; `excluded_sources()`. `CREDITS`: the credits as the pages render them, fixed at import
- **Function** `decide(shown, body_html, *, complete, placements=(), texts=None)` — a `Decision(indexable, reasons, missing, excluded, uncredited, retryable)`: the switch on, every part read, the whole text showing a text and holding none back, every source shown with an entry and not excluded, and each credit shown where it belongs (`credit_shown`: the name and every phrase in the attribution's visible text, an address beginning with the link, the licence named and linked where recorded). **Class** `Placement(source, element, within='self'|'article'|'section', optional=False)`: a text is credited before it in its own block (a scholarly text's `<article>`, the automatic transcriptions' `<section>`), a record's source in the section that shows it; a source shown with no placement is not credited. The served HTML is read as a tree (`parse`); only the attribution counts, the elements the renderers mark `class="credit"` (`CREDIT_CLASS`: `record_page._credit_html`, `_fgp_line`, `_nli_catalogue_line`, the Bodleian part's line, `_edition_line`'s credit spans, `transcription_page._heading`'s heading and citation, never a text's place), never the data around them; visible leaves out `script`, `style`, `template`, `noscript`, `hidden`, `aria-hidden="true"`, `display:none`, `visibility:hidden` and every text block (`class="text"`, `_unseen`). `Decision.retryable`: indexable but for completeness. Nothing is parsed while the switch is not on
- **Function** `record_sources(record)` / `for_record(record, body)` — the record's sources and their placements: the identification always (`identifiers`, `nli_catalogue`, in `#identification`), each part that has something to show in its own section (`_RECORD_PARTS`); the libraries' links are addresses and are not counted; an unknown part counts as a source with no entry
- **Function** `for_whole_text(body, versions, pages, texts, *, start, paid)` — the whole text's page as `render_text` drew it (`paid_window`): each scholarly text placed in its article (`transcription_page.text_id`), each automatic text in the pages section, held back when the window stopped early
- **Function** `canonical(decision, own_path, browse_path)` — an indexable page is canonical to itself (`?from=<n>` kept), any other to Browse. `web/record_page.py::_page(indexable=)` then says `noarchive` in its meta tag and `X-Robots-Tag`, else `noindex` as before
- **Function** `robots_open()` / `robots_stage()` — the switch, and an entry for the shelfmark and system number (`ALWAYS_SHOWN`) and for a source of text (`TEXT_SOURCES`): without them `closed`; without one for NLI's catalogue data `texts` (robots.txt's `*` group keeps `Disallow: /manuscript` and adds `Allow: /manuscript/*/text`, the longer rule winning under RFC 9309); with every entry, as today, `all` (`Disallow: /manuscript/*/page/` alone); `withdraw` (the switch so set): robots.txt as wide as `all` whatever the entries hold, every page noindex, no sitemap. `general_record_lines(path)` writes the lines; `llms_robots_lines()` says the same in llms.txt
- **Function** `is_search_engine(user_agent)` — `SEARCH_ENGINE_TOKENS` (Googlebot, bingbot, Applebot, DuckDuckBot, YandexBot, Baiduspider, Slurp, SeznamBot): with the switch on, a retryable page is answered to them by `web/record_page.py::_try_again_later` (503 for a record with a part unread, 429 with the limiter's Retry-After for a whole text cut by the limits; outcome `retry`), never with the cut page
- **Function** `sitemap_index_entries()` / `register_sitemap_routes(app)` / `sitemap_chunk(kind, chunk, sys_ids)` — what robots.txt opens: `sitemap-manuscript-texts-<n>.xml` (manuscripts with transcribed pages) in stage `texts`, and `sitemap-manuscript-records-<n>.xml` too in stage `all`, 40,000 a file, as many as `MANUSCRIPT_SITEMAP_CHUNKS` releases (default 0); 404 otherwise. Built once, kept gzip-compressed and sent by `web/sitemap_cache.py::chunk_response`; session-free (`framework_patches._is_crawler_file_path`). `sitemap_sys_ids(kind)` waits for the catalogue to be read to the end

## web/services.py: the shelfmark lookup

One order for a shelfmark, in one place (AI traffic PR 3a, 3b, 2026-11-27). Tests: `tests/test_shelfmark_alias_wiring.py`, `tests/test_shelfmark_alias_catalogue.py` (the real `libraries.csv`: 41 Lewis-Gibson and 17 Bodleian spellings with the alias step and without it, and every Oxford leaf cited by folio), `tests/test_record_page.py`.
- **Function** `resolve_shelfmark(query, limit=100, *, suggestions=True)` — a `ShelfmarkMatch(kind, manuscripts, total, spelling)`: `MetadataManager.resolve_catalog_form` (kind `exact` or `catalogue_form`), then the alias (`alias`, `spelling` the catalogue spelling answered), then the old resolver's similar shelfmarks (`suggestions`; skipped with `suggestions=False`), else `none`. An alias answer replaces only suggestions. Only records with a `libraries.csv` row, at every step. BLOCKING
- **Function** `alias_spellings(query)` / `_alias_lookups(text)` — pure: `shared/shelfmark_alias.py::alias_candidates` of the input, then of the input without a library's name in front (`CUL L-G Bible 6.26`); `_alias_lookups` pairs each spelling with what is looked up, the library's name put back in front (`CUL L-G Bib. VI 26`) so the resolver keeps that library (`catalog_shelfmark.named_library_exact`)
- **Function** `_first_exact_spelling(meta_mgr, lookups, limit)` — `(spelling, entries)` for the first `(lookup, spelling)` whose lookup `resolve_catalog_forms` answers with tier `exact` and a catalogue record; all checked in one pass over the index
- **Function** `shelfmark_search_retry(query)` — for the API's and MCP's Shelfmark search that found nothing: `(spelling, sys_ids)`, the first of the alias spellings and the input without a library's name in front that the resolver answers exactly (looked up with that name, so `JTS ZZ 5.5` keeps JTS's record), with the records it names; or None (nothing read when there is nothing to try or the catalogue is still loading; a failure logged, None). Its caller is `web/search_api.py::search_endpoint`'s `_run_search_sync`, which searches that spelling once more in the same worker, under the same deadline, with the same arguments, restricted to those records within the caller's filters (the Shelfmark search reads a bare `A 1` as tens of thousands of shelfmarks), and adds `shelfmark_searched_as_warning(query, searched_as)` (`warnings[]`, `docs/SEARCH_API.md`). Tests: `tests/test_search_api_shelfmark_alias.py`, `tests/test_shelfmark_alias_surfaces_real.py` (local data)
- **Method** `GenizahService.search_by_shelfmark` (Browse, Joins Lab) — the old resolver; where it names no single manuscript and `alias_spellings` is not empty, `resolve_shelfmark(..., suggestions=False)` is asked, and an `alias` answer is looked up again by its spelling, so one opens and several list as the catalogue's spelling does. Test: `tests/render_smoke/test_browse_shelfmark_alias_render_smoke.py`

## web/manuscript_limits.py

The manuscript-details counters' one owner (2026-11-27), spent by the details route (`web/chatgpt_details.py`) and the plain record page: `MINUTE_LIMITER` (30 a minute, `SEARCH_API_RATE_LIMIT` over it) and `DAILY_BUDGET` (`MANUSCRIPT_DETAILS_DAILY_LIMIT`, 2,000).
- **Function** `charge(caller)` — the minute limiter, then the day's budget; raises `APIError` 429 with Retry-After
- **Function** `make_details_daily_budget` — the budget's construction (also exported from `web/chatgpt_details.py`)
- `web/chatgpt_details.py::capture_details_event` — one `search_api_request` (endpoint `manuscript_details`) per details call, refusals included; channel `chatgpt` unless MCP marked it (`tests/test_ua_family.py`)
- `web/api_hardening.py::ua_family` / `request_ua_family` — the `ua_family` property of `search_api_request` and `mcp_tool_call`: a fixed set of User-Agent classes (`UA_FAMILIES`), never the User-Agent itself; the MCP adapter's scope mark (`UA_FAMILY_SCOPE_KEY`) wins over the header (docs/SEARCH_API.md "Usage events")
- **Function** `reset_for_tests` — called by an autouse fixture in `tests/conftest.py`

## shared/host_circuit_breaker.py

A circuit breaker per upstream host (GS-111, 2026-12-06), so one failing library never blanks another. Tests: `tests/test_host_circuit_breaker.py`.
- **Class** `HostBreaker(key, threshold, window, on_open, on_close, lock_of)` — NLI's rules: `threshold` consecutive failures open it for `window` seconds, no half-open state, recovery by time keeps the count, a success resets it; `is_open`, `retry_after`, `record_failure`, `record_success`, `snapshot`
- **Function** `host_key(url)` — the lowercased hostname; every `*.nli.org.il` is `NLI_KEY` ("nli")
- **Function** `breaker_for(url_or_key)` — the host's breaker; "nli" is `shared/nli_circuit_breaker.py`'s own instance (one NLI state). Others: `HOST_CIRCUIT_THRESHOLD` 5, `HOST_CIRCUIT_WINDOW` 60, at most `MAX_KEYS` hosts kept
- **Function** `stats()` — each non-NLI host's breaker, for the web's runtime stats

## shared/upstream_fetch.py

Fetches from a library host other than NLI, counted by its breaker (GS-111). Tests: `tests/test_host_circuit_breaker.py`, `tests/test_image_routes_host_guard.py`, `tests/test_external_manifest_host_guard.py`.
- **Function** `guarded_get(url, path=, getter=, **kwargs)` — raises `HostUnavailable` (a `RequestException` with `host` and `retry_after`) while the host is open; counts timeouts, connection errors, 5xx and 429 as failures and a 200 as success; an NLI URL passes through uncounted. Used by the library image routes in web/api.py, `MetadataManager._fetch_external_iiif_data`, `PuzzleImageService._fetch_direct_url` and the desktop image loader
- **Function** `guarded(getter, path)` — the same with getter and path bound
- **Constant** `IMAGE_TIMEOUT` (3, 15), `MANIFEST_TIMEOUT` (3, 5) — `UPSTREAM_CONNECT_TIMEOUT`, `UPSTREAM_IMAGE_READ_TIMEOUT`, `UPSTREAM_MANIFEST_READ_TIMEOUT`

## web/image_proxy_limits.py

The library image proxies' counters per address (2026-11-30): `MINUTE_LIMITER` (`IMAGE_PROXY_MINUTE_LIMIT`, 1,000) and `DAILY_BUDGET` (`IMAGE_PROXY_DAILY_LIMIT`, 6,000; 0 switches either off). Tests: `tests/test_image_proxy_limits.py`.
- **Constant** `IMAGE_PROXY_ROUTES` — the routes charged, by the name after `/api/`; a test fails when web/api.py registers an image or folio route that is not in it
- **Class** `ImageProxyBudgetMiddleware` — ASGI: a GET or HEAD to one of them is charged to `_resolve_rate_limit_key`; a spent counter is answered 429 here (Retry-After, `no-store`). Registered in web/main.py before the crawler check, so inside it
- **Function** `charge(caller)` — the minute limit, then the day's budget; raises `APIError` 429 with Retry-After
- **Function** `is_image_proxy_path(path)` — whether a request to `path` is charged

## web/upstream_admission.py

Admission per library for the image proxies (GS-111, 2026-12-06): a slow host holds only its own threads. Tests: `tests/test_upstream_admission.py`, `tests/test_image_routes_host_guard.py`.
- **Function** `host_admitted(host_of)` — registers a blocking route function as an async route: per upstream an `anyio.Semaphore` of `UPSTREAM_HOST_MAX_FETCHES` (6), at most `UPSTREAM_HOST_MAX_QUEUED` (64) waiting at most `UPSTREAM_HOST_QUEUE_WAIT` (10 s), a watcher on `receive` that gives a queued place back on `http.disconnect`; the admitted body runs in the upstream's own `CapacityLimiter`, never cancelled once started. A refusal is 503, Retry-After 2, `no-store`. The plain function stays callable as `.sync`; `host_of` None runs it in the shared pool
- **Function** `fixed_upstream(name)`, `provider_upstream`, `proxied_upstream`, `upstream_of_url(url)` — the `host_of` of the library routes, `/api/puzzle_ext_image` and `/api/proxy_image` (NLI hosts: None)
- **Function** `unavailable_response(exc)` — 503 for `HostUnavailable`, Retry-After the breaker's time left
- **Function** `upstream_stats()` — registered as the runtime stats entry `upstream_hosts`
- **Function** `reset_for_tests` — called by an autouse fixture in `tests/conftest.py`

## web/ux_timing.py

User-perceived latency, measured in the browser (PostHog `ux_timing`, 2026-10-20). Browser side: `web/static/js/ux_timing.js`; env: `UX_TIMING_ENABLED`, `UX_TIMING_SAMPLE_RATE`. Event v2 (2026-11-22): `img_final` / `img_full_ms` / `img_source`, the image the reader ends up seeing (`sharpState` follows the selector across redraws).
- **Function** `ux_done(client, workflow, outcome, *, server_ms, nav, img_selector)` — tell the page's browser an update was just sent; always pass the page's own client
- **Function** `ux_ignored(client, workflow)` — the server turned the latest action away (Enter again while a search runs); the browser keeps the earlier start
- **Function** `pending_wait_ms` — per-workflow time the browser keeps a start (a search: `WEB_SEARCH_TIME_LIMIT` + 30 s; others 60 s)
- **Constant** `WORKFLOWS` / `OUTCOMES` — the registry; triggers are elements tagged `data-ux=<workflow>` (`data-ux-enter` for Enter)
- **Function** `head_html` — the `<head>` snippet, appended to `POSTHOG_SCRIPT` (web/main.py)

## web/reconnect_backoff.py

A website restart must not reload every open tab at once (2026-10-21). Browser side: `web/static/js/reconnect_backoff.js`, inlined in `<head>` before the deferred socket.io.min.js; env: `RECONNECT_BACKOFF_ENABLED`, `RECONNECT_BACKOFF_BASE_MS`, `RECONNECT_BACKOFF_CAP_MS`, `RECONNECT_DELAY_MAX_MS`.
- **Function** `head_html` — `window.GS_RECONNECT` config, then the script inlined (never a `src` with `defer`); `''` when switched off. Added once for every page with `ui.add_head_html(..., shared=True)` in web/main.py
- **Function** `enabled` / `config` — the switch (independent of `POSTHOG_API_KEY`) and the three numbers the browser reads
- **Script** `reconnect_backoff.js` — an accessor on `window.io` wraps socket.io's `io(url, opts)`: merges `reconnectionDelay`/`reconnectionDelayMax`/`randomizationFactor` (caller keys win) and delays NiceGUI's `connect_error` handler for "Implicit handshake failed" and "timeout" by `base * 2^n`, jittered x0.5-1.5 (n: consecutive reloads in `sessionStorage['gs_reload_n']`, reset after 60 s connected); a hidden tab waits for `visibilitychange`; other errors pass through; `posthog.capture('reload_scheduled', ...)` before the deferred handler

## web/header_theme.py

The header's theme button (2026-11-22): light and dark only; parchment counts as light, so a click from it goes to dark. Parchment is chosen in Settings and the sidebar switcher. Tests: `tests/render_smoke/test_header_theme_button_render_smoke.py`.
- **Function** `header_next_theme` / `header_theme_icon` / `header_theme_label` — the theme a click goes to, and the icon and tooltip saying so
- **Function** `sync_header_theme_button` — points this page's button (marker `theme-btn-header`) at the next theme; called by the header click, the sidebar switcher and Settings

## web/hebrew_keyboard.py

The on-screen Hebrew keyboard on the /search box (pilot, 2026-11-15): a ⌨ button in the box (`query_input`'s append slot) opens keys in alphabet order, each final form beside its letter, plus space, `*`, `'`, `"` and backspace; no `?` (it switches the mode at the start of the box) and no typing with the physical keys. Browser side: `web/static/js/hebrew_keyboard.js`, which types at the cursor through the box's own `input` event, so the model and the mode-prefix detection see a key as a typed one.
- **Function** `panel_html(tr)` — the keys as `<button>`s (no script); **Function** `head_html` — the styles and the versioned `<script ... defer>` line
- **Constant** `TARGET_ATTR` / `PANEL_ATTR` / `USED_EVENT` — the box, the panel, and the event the page counts a search's keyboard use by
- PostHog, no characters: `hebrew_keyboard_opened` (page), `hebrew_keyboard_used` (script, once per search attempt; `reset_script` starts the next); no flag on `search_executed` (it carries the query), and `posthog_scrub.js` strips the query from these events' page addresses

## web/keyboard_shortcuts.py

The website's keyboard shortcuts and the card that lists them (owner, 2026-11-05). Browser side: `web/static/js/shortcuts.js` (`?` opens the card, `/` jumps to the page's `data-gs-primary-search` box or the header's go-to box), loaded by `create_layout` in web/main.py together with the trigger (not shared: the layout-less routes have no card); the card opens on the page's hidden `.gs-shortcuts-trigger` (`gs-shortcuts`) and from the sidebar's "Keyboard shortcuts".
- **Function** `sections` — the card's rows, `(keys, what they do)`, each a key a script handles: browse's key script (arrows by the page's direction, +, −, 0, F), `blau_lookup.js` (D or M tapped then a click, Alt + a click, Esc), `search.py` (Space); `PLAIN_WORDS` are actions, not keys, and `CONNECTORS` (or, then) take no "+"
- **Function** `strings` — every string the card translates (tested against `TRANSLATIONS`)
- **Function** `head_html` — the versioned `<script ... defer>` line; `''` when the file is missing
- **Function** `served_dictionaries` / `expression_dictionaries` / `dictionaries_served` / `build_card` — which dictionaries are served, by name in the panel's tab order, and which of them have the expression search now (Blau's only on a 1.1.0 sidecar); the Help page's bullets follow both; the M rows only where one is served; the card as a dialog built in the caller's slot

## web/ai_listings.py

Which AI listings are live, from production settings (docs/plans/AI_LISTINGS_LAUNCH_PLAN.md).
- **Function** `current` — the live listings (ChatGPT plugin, Claude connector), whether the GPT is still offered (no plugin, before 2026-12-11), and whether the launch is announced
- **Function** `chatgpt_target` — where /chatgpt leads: the plugin, else the GPT while it lives, else /ai
- **Function** `whats_new_suffix` — appended to the What's New key so each launch relights the unread dot

## web/release_announcement.py

The 12.0.0 lines of the New Features! menu (the desktop app's lean installer, to /download; the simpler search modes, to /search), first in the menu through `SHOWN_UNTIL` (2027-01-09), then gone without a deploy.
- **Function** `shown` — whether the lines are in the menu today (`web/main.py` puts them first)
- **Function** `whats_new_suffix` — `KEY_SUFFIX` (`'+12.0.0'`), appended to the What's New key for good, so the dot lights once for the lines and not again when they leave

## web/agent_addresses.py

The exact addresses an AI agent or a script can use to read one manuscript (AI traffic PR 3c): one list, read by `/llms.txt` (`web/api.py::llms_txt`) and the /ai page's "Addresses for AI agents and scripts" (`web/pages/ai_tools.py::_addresses`), so the two never differ. No NiceGUI import.
- **Constants** `PAGES` / `JSON` / `MCP` — each `Address`: method, path with its placeholders, English and Hebrew words, a POST's JSON body
- **Function** `groups` / `addresses` — in order; the MCP server only while `MCP_ENABLED` is on (`web/record_page.py::mcp_enabled`, read per call)
- **Function** `llms_sections` — the llms.txt sections that give them

## web/mcp_server.py

Public MCP server at `POST /mcp` (docs/plans/MCP_SERVER_PLAN.md; contract in docs/SEARCH_API.md "MCP server").
- **Function** `register_mcp_server` — adds the exact POST route, the `/mcp/` redirect and the SDK manager in the host lifespan; no route unless `MCP_ENABLED` and the facade
- **Function** `build_server` — the eight tools over one facade (`get_capabilities`, `list_manuscript_features`, `search_manuscripts`, `find_passage_parallels`, `find_chunk_parallels`, `get_research_job`, `browse_manuscript_page`, `get_manuscript_details`; chunk tool and variant levels: docs/plans/MCP_CHUNK_AND_VARIANT_LEVELS_PLAN.md)
- **Class** `_RequestGuard` — before dispatch: 64 KiB body, id/name lengths, undeclared arguments refused
- **Class** `_ReplyCap` — every reply within 100,000 bytes; streams never held; ASGI order kept
- **Function** `_run_tool` / `_start_and_wait` — one `mcp_tool_call` event per call; coded errors; in-tool wait of three polls
- **Function** `_facade` / `_with_ua_family` — the in-process facade call, marked with the MCP caller's `ua_family` (`_CALLER_UA_FAMILY`, set per call by `_run_tool`) so the facade's own events do not class httpx's User-Agent (`tests/test_mcp_server.py`)
- **Function** `how_to_cite` — page citation from `shared/transcription_credits.py`, by `text_source`; with `scope` (`shared/page_texts.py::pgp_join_scope`) when a `pgp_transcription` is a join's, from `metadata.pgp.fragments` (2026-11-29; `tests/test_browse_pgp_group.py`)

## web/search_paging.py

Paging `POST /api/search` past its first page (docs/SEARCH_API.md "Paging"). `web/search_api.py::search_endpoint` calls `begin` after the rate limits and `respond` in place of the serializer call. Tests: `tests/test_search_api_paging.py` (the small index), `tests/test_search_result_cache.py`.
- **Function** `begin(req, query, filters, sources_effective, catalog_effective, page_size, mode_ceiling)` — reads the generation token, checks a `cursor` against the request hash (400 `cursor_mismatch`) and the generation (409 `cursor_expired`), looks the search up in the cache; returns a `Paging` with `build_rows` (execute_search's `max_rows` on a miss: the page's end on a first page, at least twice its position on a later one)
- **Function** `respond(paging, rows, ...)` — serializes the built rows once, caches them when the order is complete and stable (`pageable`) and the generation did not change during the run, cuts the page, adds `next_cursor`, `request.offset` and `paging_depth_reached`; a continuation whose run is not pageable is 503 `paging_interrupted`, one whose generation changed 409
- **Function** `request_key` — the hash of everything that decides the results (not `limit`, not `cursor`); `encode_cursor` / `decode_cursor` — HMAC-signed `{v, k, g, o}`, key derived from `GENIZAH_STORAGE_SECRET` under its own label (400 `invalid_cursor`)
- **Function** `max_depth(search_mode, mode_ceiling)` — `SEARCH_API_MAX_DEPTH` (1000), never below the mode's per-request ceiling, `catalog` at most `CATALOG_MAX_ROWS`
- **Function** `pageable(search_cutoff, editions_skipped)` — no `interrupted`, `partial`, `limited` or `editions_skipped` (`capped` is pageable)

## web/search_result_cache.py

The per-process cache of complete `/api/search` results and the generation token.
- **Function** `generation_token()` — a hash of the process epoch (`_EPOCH`, random at startup) and the (mtime, size) of `watched_paths()`: the main index's `meta.json` and format marker, the editions generation's index `meta.json` and `editions_meta.json`, the FJMS, NLI crossref and catalogue text sidecars
- **Class** `ResultCache` / **Constant** `search_cache` — bounded by `SEARCH_API_CACHE_TTL` (300 s), `SEARCH_API_CACHE_MAX_BYTES` (64 MB, stored JSON bytes) and `SEARCH_API_CACHE_MAX_ENTRIES` (512), least recently used out first; an entry over an eighth of the byte bound is not stored; another generation's entries are dropped on insert. `tests/conftest.py` empties it before each test
- **Class** `CachedSearch` — one search's serialized items (JSON bytes each), total, warnings and Responsa cascade outcome; `covers(end)`

## web/api_near_misses.py

Answers for requests agents guess (2026-11-27, extended 2026-11-30); the routes stay in `web/search_api.py` and `web/mcp_server.py`, the first documentation redirects (`/openapi.json`, `/docs`, `/api/`) in `web/main.py`, which also calls `register_doc_guesses` and `register_api_guesses`; `web/record_page.py` calls `shelfmark_in_path` and `register_record_guesses`. `/browse?q=` / `query=` / `search=` is read in `web/main.py::browse_page_route`. Tests: `tests/test_api_near_misses.py`, and the record page's guesses in `tests/test_record_page.py`.
- **Constant** `SEARCH_IS_POST` / `MCP_IS_POST` — the `detail` of `GET /api/search` and `GET /mcp`
- **Function** `post_only` — 405 with `Allow: POST` and the given `detail`
- **Function** `check_sys_id` — before `BrowseRequest` is built: 400 `invalid_request` for `shelfmark=` or a `sys_id` that is not all digits (with `/manuscript?shelfmark=` and the shelfmark search), and for an empty `sys_id`; spaces around a system number are dropped
- **Function** `read_page_as_p_num` — `/api/browse`'s `page` renamed to `p_num` before the model; two different values are 400 `locator_conflict`
- **Constant** `BROWSE_PAGE_PARAMETER` — `page` in the OpenAPI description of `/api/browse`
- **Constant** `DOC_GUESSES` / `API_DOC_GUESSES` — the documentation's other guessed addresses (`/redoc`, `/swagger.json`, `/SEARCH_API.md`, ...) and their targets, at the root and under `/api`; `register_doc_guesses` adds a 307 for each
- **Function** `record_target` — where `/manuscript/<rest>` or `/manuscripts/<rest>` goes: a corpus system number (`CORPUS_SYS_ID_RE`) keeps only `text` or `page/<uid>` after it (else None, a 404); anything else is a shelfmark, slashes and all, sent to `/manuscript?shelfmark=`
- **Function** `shelfmark_in_path` — `/manuscript/<x>` with `x` not a corpus system number: 307 to the lookup (outcome `shelfmark_in_path`)
- **Function** `register_record_guesses` — after the record's routes: `/manuscript/<x>/<rest>` no page route answered, `/manuscripts`, `/manuscripts/<rest>`
- **Function** `register_api_guesses` — on the `/api` application: `/api/manuscript[s][/<x>]` and `/api/chatgpt/manuscript/<x>` (a system number: 307 to `/api/browse?sys_id=`; else 404 with what to send), `/api/chatgpt/manuscript-details/<sys_id>` (with a section: 307 to the query form; else 404 with the form and the sections)
- `web/chatgpt_api.py::register_chatgpt_api` maps only documented routes (`include_in_schema`), so the GPT/MCP facade's `/search` stays the POST search

## web/nli_image_store.py

The NLI image proxy's two disk stores (2026-10-21; docs/plans/NLI_THUMBNAIL_PREFETCH_PLAN.md). Locations from the environment on every call; every error is a miss.
- **Function** `fl_id_store_get` / `fl_id_store_put` — a manuscript's NLI image ids in `nli_fl_ids.db`, kept `NLI_DISK_CACHE_TTL` (30 days); `web/api.py::_save_nli_persistent_cache` is the one writer
- **Function** `fl_id_store_prepare` — at startup: drop expired rows (the old `nli_fl_ids_cache.json` is not read)
- Readers outside the image routes: `web/api.py::nli_fl_ids` (the routes' cached FL-id list, [] for the MARC record's partial one), for `web/page_count.py` (below)

## web/page_count.py

The page count of a manuscript the index holds no pages of (no automatic transcription; its page has `total_pages` 0). Browse Phase B and Quick View, 2026-10-29.
- **Function** `manuscript_image_count` — BLOCKING: the NLI crossref folio count, else `web/api.py::nli_fl_ids`, of the volume (manifest suffix) the page's images come from (a later volume: its own manifest only); 0 when unknown or synthetic
- **Function** `apply_page_count` — give a page with no count its count, its page number clamped into it
- **Function** `count_pages` — async: the count within `PAGE_COUNT_WAIT_S` (0.5 s), else None now and `on_late(count)` when it comes, so no view waits on the NLI manifest
- **Function** `thumb_path` — where a thumbnail lives, or None (corpus sys_ids only, widths in `NLI_THUMB_CACHE_WIDTHS`); the prefetch script is to use it too
- **Function** `thumb_get` / `thumb_put` — read / keep a JPEG (atomic write; none past `NLI_THUMB_CACHE_MAX_MB` or below `NLI_THUMB_CACHE_MIN_FREE_MB` free)
- **Function** `stats` — counters for `/_internal/memstat` (`nli_image_store`)

## web/public_pages.py

- **Function** `register_public_pages` — `/privacy` (the website's privacy policy, `web/legal/privacy.html`), `/terms`, `/support`, `/ai/privacy`, and `/.well-known/openai-apps-challenge` (only when `OPENAI_APPS_CHALLENGE` is set)

## web/health.py

- **Function** `register_health_route` — `GET`/`HEAD /healthz`: 200 `{"status":"ok"}` once the engine has started, the search index is open and libraries.csv is fully loaded (still loading: `starting`; load ended unread: `unavailable`); else 503 `starting` (with `waiting`) or `unavailable` (with `failed`), fixed check names only. Session-free, `no-store`; deploy.sh waits on it
- **Function** `mark_engine_started` — called by `web/main.py::initialize_engine` with the result of its synchronous part
- **Function** `health_checks` / `health_answer` — the three required checks, each ok / pending / failed (in-memory reads only, no waiting) / the status and body

## web/session_hardening.py

- **Function** `resolve_storage_secret` — return the stripped `GENIZAH_STORAGE_SECRET`, or refuse to start (SystemExit; never prints the value)
- **Function** `is_canonical_session_id` — whether a value is a canonical lowercase uuid4 string
- **Function** `require_session_id_validation` — refuse to start unless NiceGUI will install the validating middleware

## web/puzzle_add_link.py

- **Function** `puzzle_add_param` — the `/puzzle?add=` value for a page on Browse or Search: `<sys_id>,page:<index>[:<suffix>]`, never the locator's FL id (NLI renumbered its image ids; the Puzzle takes the image at that index of the volume's current list, `web/pages/puzzle.py::_resolve_folios(sys_id, suffix)`)
- **Function** `parse_puzzle_add` — the Puzzle's reading of that value (and of older `<sys_id>,<FL id>` links): `(sys_id, fl_id, page_index, suffix)`

## web/clipboard.py

- **Function** `clipboard_write_js` — the JavaScript expression that writes a text exactly and resolves to a bool
- **Function** `copy_text_to_clipboard` — async; copy in the browser and toast the real outcome (success / failed / unconfirmed)

## web/lists_reads.py

The Supabase reads of the /lists page and the two "Add from List" dialogs (search exclusion, Browse reading desk), each in ONE `io_bound_result.io_bound` call with the visitor's client resolved on the loop (GS-94). The number of round trips does not grow with the number of lists; a failed read is reported as failed, never as "no lists".
- **Function** `is_recent_list_entry` / `recent_list_id` — the "Recently Viewed" system list, told from the `data['lists']` already in hand (no read); `UserListsManager._is_recent_list(lists=...)` uses it
- **Class** `ListsSnapshot` — one render of /lists: `data`, `counts` (the recent list's included; None = not known, no badges), `items` of the shown list, `items_failed`, `failed`
- **Function** `read_snapshot` — BLOCKING: lists, projects, counts RPC, recent items, the shown list's items (at most five reads); `load_lists_snapshot` — the same off the loop
- **Function** `load_list_items` — one list's items off the loop (a click in the sidebar); None when not read
- **Function** `read_lists_with_items` / `load_lists_with_items` — the dialogs: lists, then every list's items in one paged read (`web/supabase_client.py::get_items_for_lists`); None when not read
- **Function** `load_deleted_lists` — the trash off the loop; None when not read

## shared/first_language.py

- The interface language of the installed program's first start (2026-12-07, the installer without research data). **Function** `first_language(base_dir, frozen=None, system=None)` — with no saved choice: Setup's language from `setup.ini` beside the program (`setup_language`; the `.iss` `[INI]` section writes Inno's `{language}`, `SETUP_NAMES`), else the Windows display language (`windows_language`), else English; a run from source (`installed()` false) or a returning user (`returning`: `config.pkl` is there; the in-app update's silent Setup takes the Windows language) stays English. `genizah_core.load_language` calls it and, in the installed program, saves the result so a later Setup in another language does not change it. Tests: `tests/test_first_language.py`

## shared/fgp_marks_legend.py

The Genuzot team's legend of transcription marks (GS-274 option A), one table for both apps.
`web/components/version_selector.py::create_version_selector` shows its "?" while a Genuzot transcription is on screen.

- **Class** `Mark` — one mark: how it looks in the text, and what it means in each language
    - Method `meaning`
- `PRAYER_MARKS` (prayer and piyyut fragments, 2024 list) and `TALMUD_MARKS` (Talmud fragments for Hachi Garsinan, 2014 list)
- **Function** `labels` — the legend's frame (title, two headings, column names) in ``lang``
- **Function** `legend_html` — the whole legend as one HTML fragment, for both apps: two headed tables
- **Function** `uses_genuzot_marks` — is ``source`` a transcription by the Genuzot team, which uses these marks?

## desktop/marks_legend.py

- **Class** `MarksLegendDialog` — the legend; non-modal, so it can stay open beside the text it explains
- **Function** `make_marks_legend_button` — a small hidden "?" that opens the legend
- **Function** `sync_marks_legend_button` — show the button iff the chooser's current item is a Genuzot transcription

(`desktop/widgets/__init__.py::text_lines_to_html` — escape page text for `setHtml`, then `\n` → `<br>`; every
desktop text-to-HTML site uses it, pinned by `tests/test_desktop_angle_marks.py`.)

## web/auth_state.py

- **Class** `GlobalAuthState` (Line 28) — singleton auth state using NiceGUI app.storage.user
    - Method `get_user` (Line 39)
    - Method `get_profile` (Line 46)
    - Method `is_logged_in` (Line 55)
    - Method `get_user_id` (Line 60)
    - Method `get_role` (Line 66)
    - Method `is_admin` (Line 72)
    - Method `is_editor` (Line 77)
    - Method `can_edit` (Line 83)
    - Method `can_comment` (Line 88)
    - Method `set_auth` (Line 93)
    - Method `_posthog_identify` (Line 102)
    - Method `update_profile_cache` (Line 115)
    - Method `clear_auth` (Line 120)
    - Method `get_username` (Line 137)
    - Method `get_headers` (Line 148)
- **Function** `do_login` (Line 154) — perform login and update global auth state
- **Function** `do_register` (Line 199) — register; signs in only when Supabase returns a session, else `{'check_email': True}` (production requires email confirmation; the same answer for an address that already has an account). The typed fields go in the metadata under `SIGNUP_PROFILE_KEY`; the database trigger writes them into the profile (`migrations/profiles_no_email_username.sql`)
- **Function** `do_logout` (Line 240) — clear auth state
- **Function** `create_login_dialog` (Line 245) — build login/register dialog
- **Function** `create_auth_buttons` (Line 421) — header auth buttons (login/register or user menu)
- **Function** `get_api_base` (Line 482) — legacy compatibility stub
- **Function** `api_call` (Line 487) — legacy API call redirector

## shared/thread_local_db.py

- **Class** `_PoolCursor` (Line 39) — the cursor `execute` returns; keeps its connection in use until `fetchall()`, `close()` or dropped
- **Class** `ThreadLocalConnection` (Line 69) — thread-safe SQLite connection pool (one connection per thread); never closes a connection a query or cursor is using
    - Method `__init__` (Line 96)
    - Method `_discard` (Line 131) — close a connection now, or when it is no longer in use
    - Method `_prune_dead` (Line 138) — close connections from dead threads
    - Method `_checkout` (Line 157) — the calling thread's connection, marked in use
    - Method `_checkin` (Line 181) — no longer in use; closes it if `close()` left it open
    - Method `_get_conn` (Line 192) — get or create per-thread connection
    - Method `execute` (Line 215) — execute SQL on current thread's connection
    - Method `executemany` (Line 219) — bulk-execute SQL on current thread's connection
    - Property `row_factory` (Line 230)
    - Method `close` (Line 241) — close all connections and reset state; waits (at most `CLOSE_WAIT_SECONDS`) for other threads' cursors
    - Method `__bool__` (Line 268) — truthy for availability checks
- **Function** `sqlite_file_uri` (Line 273) — the `file:` URI SQLite opens a path by, with `%`, `#` and `?` escaped; every run-time `uri=True` site builds its URI here (lint: `tests/test_sqlite_file_uri.py`)

## shared/sys_id_patterns.py

Canonical `sys_id` extraction patterns for BOTH namespaces (2026-08-25). Added because ~24
sites hand-rolled their own regex inline and drifted into two incompatible dialects.

**Two namespaces, deliberately disjoint:** `99` is the Genizah corpus (Alma MMS ids +
Phase-85 synthetics); `97` is the LOCAL "My Library" namespace (Phase 95,
`shared/local_sys_id.py`) — desktop-generated, never a corpus record. Do NOT unify the two
constants; they answer different questions.

**Module-level constants:**
- `CORPUS_SYS_ID_PATTERN` / `CORPUS_SYS_ID_RE` — corpus namespace only. Use for anything
  that resolves a record against corpus data: exports, grouping, allowlists, metadata.
- `ANY_SYS_ID_PATTERN` / `ANY_SYS_ID_RE` — corpus OR LOCAL. Use ONLY where a LOCAL header
  can genuinely arrive (the desktop namespace-agnostic parsers in `metadata_manager.py`).

Both are anchored with a leading `(?<!\d)`, which is load-bearing rather than cosmetic: an
unanchored corpus pattern run over a LOCAL header can match a `99` inside the LOCAL id's
random digits and return a truncated, wrong sys_id (6.36% of LOCAL ids, measured) — silent
corruption, not a silent drop.

**Public API:**
- **Function** `extract_corpus_sys_id(text)` — first corpus sys_id, or None (None for LOCAL)
- **Function** `extract_any_sys_id(text)` — first sys_id from either namespace, or None

**Enforcement:** `tests/test_sys_id_patterns.py` repo-greps every tracked `.py` and fails on
a hand-rolled pattern lacking a `sys-id-pattern-exempt: <reason>` annotation, pins each
migrated site to the shared object, and pins the never-match-LOCAL property.
`scripts/check_sys_id_prefixes.py` re-measures which prefixes the corpus actually contains.

## shared/manuscript_record.py

One manuscript's record from the local sources, for the plain record page (`web/record_page.py`, AI traffic PR 3a, 2026-11-27). Pure data: no web framework, no event loop.
- **Constant** `PART_NAMES` — the ten parts every record has: domains, catalogue, catalogue_refs, bibliography, document, pgp_editions, fgp_editions, pages, images, library_links; `OXFORD_PART` — an eleventh, which `readers` adds for an Oxford manuscript only
- **Function** `read_catalogue_refs(sys_id)` — the manuscript's numbers in the printed catalogues (`FjmsService.get_catalog_refs`, strict)
- **Function** `read_oxford_part(sys_id, meta_mgr)` — an Oxford leaf's part in the Bodleian's catalogue (`shared/codicological.py`): its id, volume, part number, the leaf the shelfmark names, the catalogue's title, contents, languages and provenance, the part's address, and the part's leaves that have a record here in leaf order; None when the leaf is in no part; parts not loaded raise `SourceUnavailable`
- **Function** `readers(sys_id, load_browse_map, meta_mgr)` — {part: a call with no arguments}; each uses the strict form of its source's reader (`strict=True`), so a failed query raises; a source not open raises `SourceUnavailable`
- **Function** `read_pages` — the browse map's pages (locator, number, volume, image id); an empty or missing map is no answer, never "no pages"
- **Function** `page_image_id(uid)` — the FL number of an `IE…_P…_FL…` locator, else None (Browse's `fl_id=`); never an image address, which NLI may have renumbered: the image links are `web/transcription_page.py::page_image_href`, by the locator's place (pages and recorded images are never paired)
- **Function** `read_document` — the one PGP document `get_document_for_fragment` selects, `DOCUMENT_FIELDS` only (never its transcription), and its `fragments` (`document_fragments(service, pgpid)`: a join's fragments in PGP's order, each once, with the sys_id of those the catalogue here has)
- **Function** `copying_gaps(detail)` — (no date, no place) over the catalogue records; for a part that was read only
- **Function** `catalogue_units(detail)` — the detail grouped by catalogue record, fields under `FIELD_LABELS`
- **Function** `automatic_transcription_credit` / `edition_credit(row, provider)` — the credits, from `shared/transcription_credits.py::resolve_transcription_credit` with the version chooser's fields: MiDRASH for the index's pages; PGP (scholar, PGP address from `read_pgp_editions`) and FGP (`pick_fgp_credit`) for each edition or translation
- **Function** `citation_text` / `size_text` / `number_text` — one line of text for a bibliography row / a size / a number
- **Class** `Part`, `ManuscriptRecord` (`complete`: every part read) — `record_from_row(sys_id, row, parts)`
- **Function** `read_library_links(sys_id, meta_mgr)` — the holding library's own links, from `shared/library_manifests.py`

## shared/page_texts.py

The scholarly texts of a manuscript, every version, and what each one is the text of (2026-11-29), for the plain pages (`web/transcription_page.py`, `web/manuscript_text_page.py`). Pure data; strict, as `shared/manuscript_record.py`. Tests: `tests/test_record_page_text.py`, `tests/test_record_page_whole_text.py`.
- **Function** `read_page_versions(sys_id, provider, p_num=, total_pages=, page_text=, fgp_enabled=)` — one provider's texts of one page, by the version chooser's own rule (`shared/fgp_service.py::filter_sources_for_page` with `displayed_folio_label` / `displayed_fgp_image_number`), so the plain page, Browse and Quick View offer the same versions
- **Function** `read_manuscript_versions(sys_id, provider, fgp_enabled=)` — one provider's texts of the manuscript, each once and whole
- **Function** `read_pgp_sources` / `read_fgp_sources(sys_id, enabled=)` — the chooser's sources with their texts; PGP's with the document's address and fragments; FGP switched off is no texts, FGP not open raises `SourceUnavailable`
- **Class** `Version` — `key` ('pgp:1738'), `provider`, `translation`, `credit`, `text`, `where` (the source's word for its place), `fragments` (a join's, when PGP's document has several), `whole` (the text of the whole document or manuscript), `part` (narrowed to the page)
- **Function** `in_reading_order(pgp, fgp)` — editions (PGP's, then FGP's), then translations; `cut_text(text, cap)` — the API's own cut
- **Function** `pgp_join_scope(names)` — the sentence that a PGP text is the text of one document made of several fragments: the plain pages' (`web/transcription_page.py::scope_html`) and the MCP tool's `how_to_cite.scope`

## shared/library_manifests.py

The holding library's own links for one manuscript, other than NLI's, for the plain record page (2026-11-28): IIIF manifests, per-item catalogue record files, and Oxford's leaf images and volume page. Local reads only, never fetched here; each address THIS manuscript's by the app's own rule. Cambridge (CUL, Mosseri): `MetadataManager.resolve_cambridge` (a record of several items gets each), its manifest and its TEI record. JTS: the Figgy manifest of exactly an image's shelfmark (`NliCrossrefService.get_jts_manifest_exact`, no suffix stripped). Manchester: LUNA's manifest of each image, by its file name (`get_manchester_luna_id(strict=True)`). Penn (Katz): the manifest of each item `nli_crossref_service.katz_items` gives. Oxford: Browse's `codicological.get_bodleian_links` at the record's level (the shelfmark's leaf, recto and verso, and the volume). BL and the rest: none. Strict: a source not open or not loaded raises `SourceUnavailable`, a failed read raises.
- **Function** `read_library_links(sys_id, meta_mgr)` — [{library, kind, part, format, url}]; [] when the local data names none exactly
- **Constant** `KINDS` — 'manifest', 'record', 'image', 'volume'
- **Constant** `CAMBRIDGE` / `PRINCETON` / `MANCHESTER` / `PENN` / `BODLEIAN` — the libraries as the page names them; `BROWSER_CHECK` — those whose site answers a script with a browser check (the Bodleian, measured 2026-11-28)
Tests: `tests/test_library_manifests.py`, `tests/test_record_page_library_files.py`.

## shared/search_mode_examples.py

What the search box says in each search mode (owner's design and wording, 2026-11-18): `MODE_EXAMPLES`: mode -> (lead, its examples). `mode_lead(mode, tr)` what to type in the mode; `mode_placeholder(mode, tr, choose=random.choice)` "For example:" and one of the mode's examples, the example isolated right to left and an English line left to right (the website's box is always right to left). Unknown modes and PGP Tags get Exact's. Used by `web/pages/search.py` (`_show_mode_example`, on every value of the Mode list: the lead is the box's stacked label, the example its placeholder) and `desktop/catalog_search.py::show_mode_examples` (on every row of the desktop's mode combo, from `GenizahGUI.create_search_tab`: the example is the placeholder, the lead heads the tooltip above the shortcuts). Tests: `tests/test_search_mode_examples.py`, `tests/test_desktop_mode_examples.py`, `tests/render_smoke/test_search_mode_placeholder_render_smoke.py`.

## shared/shelfmark_alias.py

The exact spellings worth trying for a loosely written shelfmark, pure (standard library only, no I/O). `alias_candidates(query)` rewrites a complete shelfmark (collection, series, volume, number) into the catalogue's words: `L-G Bible 6.26`, `Lewis-Gibson Bible 6.26` and Cambridge's `MS-LG-BIBLE-00006-00026` give `L-G Bib. VI 26`; the Bodleian's `Bodl. MS Heb. e. 25, fol. 5`, `MS Heb. e. 25 f. 5` and `Oxford, Bodleian Library, MS Heb. e. 25/5` give `MS heb. e.25/5` (the library's name dropped, `fol.` / `fols.` / `f.` read as the leaf). Empty for a partial shelfmark, another collection, a volume the series does not have, or a spelling that is already the catalogue's. It only proposes spellings: an alias changes how a shelfmark is written, never which manuscript is meant, and the caller checks each candidate against the resolver, exactly. The rules are the table `ALIAS_RULES`, one rule per collection: `LEWIS_GIBSON`, a `CollectionRule` with its `SeriesRule`s (`Ar.` I-II, `Bib.` I-VII, `Lit.` I-III, `Talm.` I-II), and `BODLEIAN`, a `LeafRule` (series letters a-g, a volume, a leaf of digits only: `fol. 5a` and `fols. 5-6` give nothing). Called by `web/services.py::alias_spellings` (the record page, Browse, Joins Lab, the API and MCP Shelfmark search). Tests: `tests/test_shelfmark_alias.py` (against `libraries.csv`, including the table's series and volumes, the Bodleian's letters, and every Oxford `MS heb.` shelfmark cited by folio).

## shared/shelfmark_tree_service.py

Read-only reader of the shelf tree, `shelfmark_tree_data/shelfmark_tree.db` (library > collection > volume > shelfmark, as the FGP "find a fragment" screen has it; built by `scripts/build_shelfmark_tree.py` from the FGP dump and `libraries.csv`, gated by `scripts/verify_shelfmark_tree_sidecar.py`). Fail-closed: `is_ready()` False with `unavailable_reason` on a missing file, another schema version or a wrong leaf count, and every query answers empty. `children(node_id=None)` the next level in shelf order (libraries first by size); `leaves(node_id, offset, limit, filter)` the shelfmarks of a node, paged, the filter matching the shelfmark, FGP's shelfmark or the Oxford Part; `path_of(sys_id)` every placement of a manuscript with its node path; `neighbours(placement_id)` previous and next on the shelf across ranges, volumes and collections, None at the library's ends; `sys_ids_under(node_id)` each manuscript once; `leaves_under(node_id, direct=False)` / `members_under(node_id, direct=False)` each manuscript once by its first place inside the node, with `sys_ids_under`'s order and catalogue policy (`direct`: the node's own shelfmarks only; `members_under` cached), what a whole-node choice resolves to; `search_nodes(node_id, text)` / `search_leaves(node_id, text)` the volumes, groups and shelfmarks anywhere under a node (a reader who knows the shelfmark); `shortcuts()` the libraries shown inside another (Mosseri, Lewis-Gibson in CUL); `locate(text, library=None)` the collection or volume a typed shelfmark starts with (by its name or, for a collection, by the shelfmark heads its leaves use, `node_alias`: CUL "Oriental" by `Or.`), ambiguity across libraries reported; `ShelfLeaf.as_selection()` the picker's output `{sys_id, shelfmark, placement_id}`. `get_shelfmark_tree_service()` / `reset_shelfmark_tree_service()` the process-wide instance, `peek_shelfmark_tree_service()` without opening it, `shelfmark_tree_enabled()` the `SHELFMARK_TREE_ENABLED` switch (on unless set off). Served on the website through `web/shelfmark_tree_assets.py`. Tests: `tests/test_shelfmark_tree.py` on `tests/shelfmark_tree_fixture.py`.

## shared/shelfmark_tree_view.py

What both apps' shelf pickers and Browse show from the shelf tree, pure (no Qt, no NiceGUI): `display_name(node, lang)` (the Hebrew name where the tree has one), `is_top_library` (the libraries listed first by size), `start_at(service, where)` the path (and leaf) a picker opens at from a `sys_id`, a placement id, a node id or a typed prefix, `place_of(service, sys_id, placement_id)` the place the reader arrived by or the first, `crumbs` (ranges left out), `position` ("7 of 279" in the volume or collection), `direct_index` (for paging to a leaf). Tests: `tests/test_shelfmark_tree_view.py`.

## shared/shelfmark_tree_columns.py

The columns a shelf picker draws, in both apps, pure (no Qt, no NiceGUI): `load_view(service, path, filters, shown, lang, labels)` the node columns (libraries largest first then A-Z with the shortcuts, `library_rows`; a column's filter searching the volumes, groups and, with a number, the shelfmarks below), the chosen node's own shelfmarks paged, and the breadcrumb; `leaf_in_view(view, leaf, columns)` whether a shelfmark is still in the lists a view draws (its own list, whatever its filter hides, or a row a column's filter found among `columns`, the ones on screen, `shown_columns`): the details pane and the single choice follow it in both apps, a shelfmark left behind no longer shown or chosen (owner, 2026-11-22); `settle` / `passed_through` (a level with one child and nothing of its own is no choice), `hint` / `part_text` (a shelfmark's tooltip), `restates` (a call number that is only the shelfmark again, after "Ms." or a library's name: left out of the tooltip and the details pane), `NODE_ROWS`, `WIDE_COLUMNS`. The web dialog and the desktop widget only draw what it returns. Tests: `tests/test_shelfmark_tree.py`, `tests/test_shelfmark_tree_view.py`.

## web/shelfmark_tree_assets.py

Whether the website serves the shelf tree: `shelf_tree_service()` answers the opened, checked service only when `SHELFMARK_TREE_ENABLED` is on (default) and `shared/shelfmark_tree_service.py` accepted the file; `open_shelf_tree_on_startup` opens it once off the loop (`web/main.py`). Tests: `tests/test_shelfmark_tree_view.py`.

## shared/shelfmark_tree_limits.py

How much the multiple-choice shelf picker takes, checked when ticking (owner, 2026-11-21), and the chips'
names. `SelectionLimit(max_items=None, max_pages=None, pages_of=None, base_ids=None, base_items=None)` (`base_items()`:
a host whose items are not one per manuscript, the Puzzle's fragments, counts those instead): counts the union of
what is ticked and what the host holds (`base_ids()`, read at each question: the desk's manuscripts, or the
one shown that a new desk begins with; the Puzzle's canvas), each manuscript once; `refusal(before, after)`
is a `Refusal(unit, limit, total)` only for a change that adds past a limit (removals always pass);
`node_too_big(node, scope=ALL, service=None)`: its box by the stored `manuscripts` (distinct; nothing read);
"Select all" over a node that also holds volumes (`DIRECT`) by its own shelfmarks, `direct_leaves` (placements)
as a bound and, past it, the node's own distinct manuscripts through `service`, `count_too_big(count)` for a known count; `take(ids_in_order)` what a
host applies, a beginning of the choice that fits. `limit_for(purpose, pages_of=None, base_ids=None)`:
`reading_desk` 30 manuscripts and 1,000 pages, `puzzle` 30, `join` 30, `lists` 2,000, an exclusion None; the
Puzzle and a join (`FRAGMENT_PURPOSES`) count fragments and their refusal says "Up to {n} fragments here".
`desk_pages_function(page_count, fallback=None)`: never below what the desk draws, the larger of the index's
pages (`SearchEngine.page_count`) and `fallback` (default the web's 2 images; the desktop passes its image count). `refusal_message(refusal, tr)`; `chosen_text(count, tr)` the count of what is chosen ("1 shelfmark chosen", "2 shelfmarks chosen"), both apps' pickers. `library_code(service, library_id)` (the code the apps use: the
library's short name when it is one of its `codes_of_library`, else its code) and `chip_name(service, chip,
lang, code_of=None)` ("CUL T-S 32"; `code_of(sys_id)`, the manuscript's own `libraries.csv` code, comes first). Tests: `tests/test_shelfmark_tree_limits.py`.
## shared/shelfmark_tree_details.py

The shelf pickers' details pane, both apps (round 3, 2026-11-21): what the shelfmark clicked last has, not where
it is. `item_details(service, leaf, lang, *, meta_mgr=None, page_count=None, page_texts=None)` from local data
only: `shelfmark`, `others` (`other_shelfmarks`), `part`, `title`, `subjects`, `date` (through
`shared/fragment_details.py::fetch_fragment_details`), `pages`, and from one reading of all the index's pages
(`SearchEngine.page_texts`, one at a time; `read_pages`) `text_pages` (how many have text), `text` (round 4: the
text box, the pages as stored from the first that is `readable` -- a long manuscript's first page only when no
other has text -- or else the first with any text, a short manuscript's few lines enough to read, 3 pages and
6,000 characters at most), `transcriptions` (the scholarly ones: PGP editions, FGP digital editions, the editions
filter's rule), `joins` (PGP documents of several fragments, FJMS join groups, each partner the shelf holds named
by its row's label, `_shelf_names`; `add_joins` adds the community's, one partner once), `comments` (None:
each app's community client fills it), `catalogue` / `bibliography` (FJMS counts) and `links`; never raises.
`field_lines(details, tr)` the pane's labelled fields, the same in both apps (round 4: pages and with text,
catalogue and bibliography entries, scholarly transcriptions, comments, date, subjects; the joins and links are
each app's blocks); `thumbnail_url(sys_id, meta_mgr)` apart (it may ask NLI). The columns give each shelfmark row its `title`
(`shared/shelfmark_tree_columns.py::load_view(title_of=)`, `short_title`, `leaf_tooltip`), and the library
filter matches both names, the short name and the codes (`ShelfmarkTreeService.library_codes`).
`shared/shelfmark_tree_view.py::CRUMB_SEP` is the web breadcrumbs' arrow, one mirrored character in both
languages (the desktop writes each language's own: a QLabel does not mirror a lone arrow). Tests: `tests/test_shelfmark_tree_round3.py`, `tests/test_shelfmark_tree_round4.py`.
Round 5 (2026-11-25): `thumbnail_url(sys_id, meta_mgr, width=400)` asks NLI at a width (`sized_image_url`
rewrites NLI's `/full/400,/`; any other address as it is), and `page_image_urls(sys_id, meta_mgr, width=400)`
every image of the manuscript in order (`MetadataManager.fetch_volume_manifest`, blocking), for the desktop
pane's previous / next. Tests: `tests/test_shelfmark_tree_round5.py`.
The quick look (2026-11-25): `look_width(box_width, box_height, aspect)` is the width a picture is asked for
to fill the window (fitted, rounded up to `LOOK_STEP` 200, between `LOOK_MIN` 400 and `LOOK_MAX` 1,600),
`look_sharp_width(width)` its zoomed copy (twice, up to 2,000), `image_key(url)` an image's NLI id whatever
width asks for it, `opening_image(library_code, total)` the image the details and the quick look open on (a
`MICROFILM_LIBRARIES` microfilm's middle one, past its START frame and card). Tests: `tests/test_shelf_picker_desktop_quicklook.py`.

## shared/shelfmark_tree_signs.py

The signs on both apps' shelf picker rows (round 4, 2026-11-22), pure: `SIGNS` (`pgp`, `edition`, `join`),
`SIGN_LABELS`, `shelf_signs()` the process's one `ShelfSigns` (`load()` blocking and once, off the UI thread /
event loop; `ready`; `of(sys_id)` in `SIGNS` order, none before the load), `signs_text(signs, tr)` for a
tooltip. Each sign is a corpus-wide set read by the details pane's rules: a PGP link
(`get_all_pgp_link_sys_ids`), a scholarly transcription (PGP editions and FGP digital editions), a join (PGP
documents of several fragments, `get_all_joined_sys_ids`, and FJMS join groups,
`FjmsService.get_all_joined_sys_ids`; the community's joins are named in the pane only). Tests:
`tests/test_shelfmark_tree_round4.py`.

## shared/shelfmark_tree_rows.py

The shelfmarks pane's table and thumbnail views in both apps' shelf pickers (2026-11-22), pure: `VIEWS`
(`list`, `table`, `gallery`), `SIZES` (the Joins Lab's `s` / `m` / `l` / `xl`), `normal_view`, `normal_size`,
`read_choice` / `choice_value` (the stored choice, `STORAGE_KEY`; anything unknown is the list, medium),
`folds_columns` / `shown_columns` (the layout rule: the table and the thumbnails keep only the last node
column while a shelfmarks pane is shown), `COLUMNS` (the desktop results table's words: Shelfmark, Title,
Snippet, Domain, Pages, Printed, PGP, Edition) and `HEADER_TIPS`. `row_details(sys_ids, lang, *, meta_mgr,
page_count, page_texts, thumb_of)` answers a page of shelfmarks at once (blocking, off the UI thread / event
loop; never raises, a failed source leaves its field None): title (catalogue row), `snippet` (the details
pane's rule on the first `SNIPPET_PAGES` pages, read one at a time, on one line), pages, printed and domains
(FJMS batches), PGP (`get_sys_ids_with_transcriptions`, the green badge), edition (PGP editions and FGP digital
editions: the row sign's rule), thumb (`thumb_of`, only an address the app names without the network).
`wanted(sys_ids, known)` batches what a view still lacks, `PAGE_SIZE` at a time. `DETAILS_KEY` /
`details_shown(value)`: whether the reader keeps the details pane shown (round 5; hidden only when `False` was
kept). Tests: `tests/test_shelfmark_tree_rows.py`.

## shared/shelfmark_tree_selection.py

What a reader has chosen in the shelf picker's multiple-choice mode, for both apps, pure (no Qt, no NiceGUI): a `Selection` of `Chip`s in the order chosen, each a shelfmark (a placement) or a whole node (`scope` `all`, or `direct`: a node's own shelfmarks; `scope_for(node)`); a whole volume is one chip whose `removed` holds what was unticked inside it. `add_leaf`, `add_node` (previous choice and all the node's manuscripts; covered chips fold in; a node inside a chosen one is ticked again there), `drop_leaf`, `drop_node` (out of every chip), `remove_chip`, `clear`, `consume(applied_ids)` (a partial application keeps the rest); `count` of distinct manuscripts, `chip_count`, `node_state` (all / some / none); `resolve_entries(service)` the picker's contract `{sys_id, shelfmark, placement_id}` in the order chosen, corpus ids only, `sys_ids`, `summary` (a host's label); `to_dict` / `from_dict` (versioned JSON, never raise), `prune(service)` (brought up to a rebuilt tree; nothing dropped when the tree is not served). Changes take `members_function(service)`. Tests: `tests/test_shelfmark_tree_selection.py`.

## web/reading_desk_handoff.py

Several ticked in the header's or the home page's shelf picker, opened in Browse's Reading Desk: `stage_for_reading_desk(entries)` keeps them once, in order, corpus ids only, in `app.storage.user` (`reading_desk_handoff`, through `web/safe_storage.py`) and answers `/browse?sys_id=<first>&place=..&desk=shelf` (None when there is nothing to keep or the write was refused); `open_in_reading_desk(entries, label)` is the pickers' `on_several` (keeps them, goes there, answers the ids handed over); `take_reading_desk_handoff(sys_id)` is Browse's (`create_browse_page(desk_from_shelf=True)`): the list, taken once, when it begins with the manuscript the address names and is at most `HANDOFF_MAX_AGE` old, opened by `_browse_open_chosen` (the first there, the others in a desk begun with it; the desk kept from before is not restored); without it the address opens its manuscript. `choice_limit()`: the tick limit of Browse's picker (30 manuscripts, 1,000 pages), so a new desk holds all that is ticked. Tests: `tests/test_reading_desk_handoff.py`, `tests/render_smoke/test_shelf_pick_hosts_render_smoke.py`, `tests/render_smoke/test_header_search_render_smoke.py`, `tests/render_smoke/test_shelf_pick_multi_hosts_render_smoke.py`.

## web/shelf_selection_store.py

Where the website keeps a pending choice on the shelf (D12): `load_selection(purpose, owner)`, `save_selection`, `clear_selection` in `app.storage.user` through `web/safe_storage.py` (each answers False when the storage refused; a clear through `safe_user_remove`, which tells a refusal from an absent key), keyed `shelf_selection:<purpose>:<account>`; `current_owner()` the signed-in user's id or `anon` (a picker binds to the account it opened under). Purposes: `search_exclude`. Tests: `tests/test_shelf_selection_store.py`.

## web/components/shelf_selection_lists.py

`save_selection_as_list(lists_mgr, name, sys_ids, list_id=None)`: a choice on the shelf as one of the reader's lists, both writes through `run_lists_write`; `SavedList.complete` False when the list was made but not filled (a retry passes `list_id` and fills it). Tests: `tests/test_shelf_selection_store.py`.

## web/components/shelfmark_tree_picker.py

The web "Pick from the shelf" dialog: `open_shelf_picker(container, service, on_pick, start=None, title=None)`. Libraries as "City, Library" (two lines, never cut), largest first then A-Z, with the shortcuts (↪); a library's only collection skipped; a column's filter also searching the volumes and shelfmarks inside its groups and ranges. Columns (the last three levels of the path and the chosen node's shelfmarks) on a wide screen, one level at a time on a phone (CSS shows the last panel, with a back arrow); a filter and counts on every column, "Show more" paging, a level with one child passed through, the breadcrumb back to any level; opened at a manuscript it marks and scrolls to it. Single choice: a click on a shelfmark calls `on_pick({sys_id, shelfmark, placement_id})` and closes. Multiple choice (`mode='multi'`, `purpose`, `on_confirm`, `confirm_label`, `lists_mgr`; PR 4): a box on every shelfmark and every node below the libraries (ticks without opening), "Select all in <node>" over the shelfmarks shown, a chips bar with "+N more" (D11), the count of manuscripts chosen, Clear, Save as a list and the confirm button; the choice is a `shared.shelfmark_tree_selection.Selection` kept per reader and purpose (`web/shelf_selection_store.py`), changed one change at a time off the loop; `on_confirm(entries, label)` answers None (all taken) or the ids it took, the rest stay chosen. Used by `web/pages/search.py` (Exclude known manuscripts > Pick from the shelf, `_exclude_from_shelf`, through `_add_exclusion_sources`, the one add path of every exclusion tab). Used by `web/pages/browse.py` (the "Pick from the shelf" button beside Go, and each level of the place on the shelf in the header). Tests: `tests/render_smoke/test_shelf_picker_render_smoke.py`, `tests/render_smoke/test_shelf_picker_multi_render_smoke.py`, `tests/render_smoke/test_exclude_from_shelf_render_smoke.py`. `switch_label` (handoff DX16): a switch in the header between the two modes, flipped in the same open dialog at the same place (the multiple choice's chips and foot shown or hidden, the columns drawn again); the host gives what both need (`on_pick`, `purpose`, `on_confirm`), `mode` the one it opens in (Browse's "Open more than one"); not flipped while a confirm or a save is under way. Round 3 (handoff DX19-DX25): in the single choice a click, Enter or Space selects a shelfmark (`stp-on`, `aria-selected`, rows `role=option` in a `listbox`) and the foot's button picks it (`pick_label`: "Open" where the pick opens the manuscript, the host's words elsewhere, "Select" by default; testid `shelf-picker-confirm`); a double click, or Enter on the selected row, is that button; opened at a manuscript, it is the one selected. `add_to=True` (Browse, the header, the home page): "Add to List" and "Add to Puzzle" beside it in both modes, on the selected shelfmark or the ticked ones, the ticks kept (single: `web/components/add_to_list_dialog.py::show_add_to_list_dialog` over the picker, which stays open, ; several: the picker's own Add to List, `save_as_list`, into one of the reader's lists (`_list_options`, not the system or recent lists) or a new one, up to `limit_for('lists')`, and `web/joins_lab_storage.py::stage_fragments_for_puzzle(..., source=PUZZLE_STAGING_SOURCE_SHELF)` then `/puzzle`, up to `limit_for('puzzle')`, one as several: `?add=` takes it whatever the canvas holds; the Puzzle's hand-off (`web/pages/puzzle.py::auto_add_bulk`) charges a fragment once its key is known, `_add_fragment_by_sys_id(room_for=)`, and waits for images still loading before it turns one away). The multiple choice's "Save as a list" is that Add to List in every host. Node boxes only with `node_boxes=True` (the search's exclusions, DX23); elsewhere a whole node is taken by "Select all in <node>" alone. The pane at the dialog's end side (`.stp-details`, below the columns under 1180px; testid `shelf-details`) shows the shelfmark clicked last in either mode and what the manuscript has (DX25 as revised): `shared/shelfmark_tree_details.py::item_details` (with `web/services.py::page_count` and `SearchEngine.page_texts` once the index is ready: a few lines of text) and its `facts` lines, then the thumbnail by the site's own image routes (`_thumbnail_src`: `web/components/candidate_grid.py::build_thumbnail_url`, never NLI's own address; hidden when it fails), then what only the community database knows (`_community`: `web/supabase_client.py::get_fragment_joins` and a count of public comments, through the anonymous public client; `add_joins(..., 'community')`), each in `run.io_bound`, a newer click winning (`pane['gen']`); empty: "Choose a shelfmark to see it here". A shelfmark's tooltip is its name (with its Part or other call numbers) and, on its own line, its title (`load_view(title_of=_title_of)`, `libraries.csv` through `state.meta_mgr.csv_bank`; `leaf_tooltip`, `.stp-tip`). The breadcrumb's arrow is `shared/shelfmark_tree_view.py::CRUMB_SEP` in both languages, as on Browse's place on the shelf. Tests: `tests/render_smoke/test_shelf_picker_round3_render_smoke.py`. Round 4: the pane is labelled fields (`data-field`: the shelfmark and its other shelfmarks, the title, `text` -- every page's text as stored, each under "Page N", in a read-only box that scrolls, `.stp-d-textbox` -- then `shared/shelfmark_tree_details.py::field_lines`, each label bold, filled again when the comments are counted, the joins and the links, which a phone shows right under the shelfmark); the pane is not a live region. A join whose partner has a place (`_places_of`, `place_of`, read with the details off the loop) is a link that takes the dialog to it (`reveal`: the filters on its way dropped, its page of the list drawn, selected, the pane on it), and in a picker with the multiple choice a box (`data-join-box`, `tick_partner`) that chooses it as its box in the list would, turning the multiple choice on (`set_mode`, which the header's switch uses too); one with no id or no place is its shelfmark alone. A shelfmark's row has its signs (`shared/shelfmark_tree_signs.py::shelf_signs`: PGP's badge and a scholarly transcription's icon as in the search's results, a link icon for a join; `_sign_marks`, `data-signs`), loaded once for the server in `run.io_bound` (`load_signs`): the rows are drawn without them and each list drawn again when they come; the tooltip names them. Tests: `tests/render_smoke/test_shelf_picker_round4_render_smoke.py` (render tests stub the signs and the community read, `tests/render_smoke/conftest.py`). Views (2026-11-22, `shared/shelfmark_tree_rows.py`): a switch in the shelfmarks pane's header (`view_switch`, testid `shelf-views`, buttons `data-view`: List, Table, Thumbnails, and the Joins Lab's Small / Medium / Large, testid `shelf-thumb-size`), kept per reader (`safe_user_set(STORAGE_KEY, choice_value(...))`, `_view_choice`). In the table and the thumbnails only the last node column is drawn (`shown_columns`; a partial redraw only while the folding is the one on screen, `st['folded']`). Every view's shelfmark is `leaf_el` (events, `one['rows']`, `ms['ticks']` with the tick icon); the table (`.stp-table`, `.stp-thead` from `_header_html`, rows `.stp-trow`) and the tiles (`.stp-tile`, `_tile_html`) hold one `ui.html` of escaped cells (`_cells_html`: Shelfmark with its join sign, Title, Snippet, Domain, Pages, Printed, PGP, Edition), drawn again by `refresh_cells` when `load_rows` (one draining loader a dialog, `row_details` in `run.io_bound` a page at a time, `wanted`; details by sys_id, thumbnail addresses by width, `_THUMB_WIDTH`) brings them. The images load once in sight, four at a time (`_THUMBS_JS`, `window.__stpThumbs`); the pane takes the tiles' address when they have one (`known_thumb_url`), else one of their width. The table's headings carry grips (`.stp-rsz`, `_RESIZE_JS`: the widths in a style of their own, `#stp-tcols-style`, kept in localStorage `stpTableCols`, a double click restores them). Tests: `tests/render_smoke/test_shelf_picker_views_render_smoke.py`. Round 5 (2026-11-25): the header's `shelf-details-toggle` (`set_pane_hidden`: `stp-pane-hidden` on the main area, a wide screen only; kept per reader under `DETAILS_KEY`) hides the pane; Extra large (`xl`, `.stp-size-xl`, `_THUMB_WIDTH['xl']` 800); the box before the joins' caption (`shelf-joins-all`, `ms['jall']`, all / some / none by `_joins_state`, kept by `paint`; with two partners or more on the shelf; `tick_partners`, one `change`: all, or none when all are chosen); a join's box, or that box, ticks the shelfmark the pane shows too, first, as the desktop does (`_add_with_shown`; unticking takes out the partners alone); under the pane's picture previous / next (`load_pages`: `_image_total`, `web/api.py::nli_fl_ids`, off the loop; `_page_src` by page; `step_page`, `prefetch_page` asks the browser for the next; testids `shelf-details-pages`, `shelf-page-prev`, `shelf-page-next`); the picture in `.stp-d-zoom` (`shelf-details-zoom`) zoomed in the browser by `_ZOOM_JS` (`__stpZoom.init` / `by` / `reset`: the wheel at the pointer, `shelf-zoom-in` / `shelf-zoom-out`, a drag, a double click; past 1 the address's `width=` asked again at 1,200), run through `_run_js(element, code)`; a page step fits it again. The keyboard (owner, 2026-11-25): `_KEYS_JS` (`window.__stpKeys`, run with every `after_draw`; `fix()` also on any change of the card's lists): each `.stp-list` one Tab stop (rows `tabindex=-1` but the roving one), arrows / Home / End / PgUp / PgDn, by rows and columns in a grid; in a column the arrow forward opens the row (`pending` `into`) and the arrow back goes to the list before or presses `.stp-back` (`up`); from a list Ctrl + an arrow presses `shelf-page-prev` / `next`, + / - / 0 the zoom, 1 / 2 / 3 the view buttons, [ / ] the next `shelf-thumb-size` button (`leaves`: the keyboard back on the same row once drawn); Tab / Shift+Tab from a list to the next / previous list alone (past the ends the page's order), Tab in a filter into its list, F6 / Shift+F6 `leave` the lists (`focusables`, `lastList`); Ctrl+F the list's filter, Esc from a filter back to its list (the dialog's own Esc swallowed), Alt+D `shelf-details-toggle`; keys by `code` where a layout changes the letter. A node row with a box ticks it with Space; S clicks the switch; Enter on a ticked-mode row is `enter_several` (the confirm; with nothing ticked, the row first). The focused row is framed inside it (the site's `:focus-visible` ring is outside). `__stpZoom.rotate(id, ±90)` (`shelf-rotate-left` / `-right`): a quarter turn about the middle, scaled to the box on its side. `web/static/js/shortcuts.js`: W opens the picker (`shelf-picker-open`, else `header-shelf-pick`). Tests: `tests/test_shelf_picker_web_keys.py` (Node's Playwright, skipped without it). Tests: `tests/render_smoke/test_shelf_picker_round5_render_smoke.py`.

The quick look (2026-11-25): one shelfmark's picture filling the window, a maximized dialog built once a
picker (`build_look`), opened by Q on a row (`_KEYS_JS` dispatches `stp-look` with the row's placement id,
`look_by_row`) or the pane's `shelf-quick-look` button (at its page, its turn copied in the browser).
`_look_pages` (off the loop) gives each image's address by the site's routes with `__W__` for its width;
`_LOOK_JS` (`__stpLook.show`) shows the picture at hand, asks for the page at the window's width (the formula
of `shared/shelfmark_tree_details.py::look_width`) and fetches the next image and the next shelfmark's first
ahead, and fits the picture to its place (`fit`); while it waits the stage has `stp-look-wait` (the picture
at hand blurred, `stp-look-spin`), and an image without an address is never drawn. `_opening` /
`_look_pages` give the image it opens on (`opening_image`), for the pane too; its keys press the bar's buttons (`shelf-look-*`).
`look_step` goes on past the list's ends by `ShelfmarkTreeService.neighbours`; closing outside the list `reveal`s it. `_ZOOM_JS.sharpen` asks a zoomed picture for twice
its width (at least 1,200). Closing goes back to the list at the shelfmark seen last (`look_closed`). Tests:
`tests/render_smoke/test_shelf_picker_quicklook_render_smoke.py`, `tests/test_shelf_picker_web_keys.py`.

## shared/results_count.py

How a results count is worded, once for both apps: "133 Results, in 113 shelfmarks" (the results, and the shelfmarks -- catalogue records -- they are in, which Search within searches). `number(n, capped, sep)`; `results_text(n, tr, capped, sep)` ("1 Result" for one); `in_shelfmarks_text(shelfmarks, tr, ...)` ("in 1 shelfmark"; '' for none); `results_in_text(n, shelfmarks, tr, ...)` the count line; `searching_within_text(shelfmarks, tr, ...)` the badge after Search within. A cut-off list ("+") stays plural. Callers: `web/pages/search.py::_results_text` and the refine badge, `web/pages/parallels.py` (the summary's count), `genizah_app.py` (`GenizahGUI._in_shelfmarks_note`, the "Search completed" and restore messages, the refine badge). Tests: `tests/test_results_count.py`.

## shared/search_serializer.py

Phase 77 single-source-of-truth serializer for the "Claude-friendly JSON" payload shape. One module powers both download handlers (`/api/export/json`, `/api/export/parallels/json`) and Phase 78+ API responses (`/api/search`, `/api/parallels`); modifying `_serialize_item()` updates download AND API in lockstep per EXPORT-03.

**Module-level constants:**
- `SCHEMA_VERSION = 1` (Line 52) — bump on incompatible envelope/item shape changes
- `PAGE_IMAGE_NO_NLI_LIBRARIES` — the libraries NLI's by-place route never answered on the live site (Oxford, Mosseri, Lehmann, Geneva; 2026-11-28); `page_image_route` gives them no address, and every other library NLI's route (best-effort for libraries not measured)
- `_filename_counter` (Line 72) — module-level `itertools.count()` for filename uniqueness without `time.sleep` per HIGH-06

**Public API (5 exports):**
- **Function** `serialize_search_payload` — emit envelope `{schema_version, source: 'search', query, mode, gap, filters, count, total, warnings, generated_at, results: [...]}` for /search results
- **Function** `serialize_parallels_payload` — emit envelope with separate top-level `results[]` and `filtered[]` arrays per D-11; one result per manuscript with `matches: [{chunk_index, source_chunk_text, manuscript_snippet, score}, ...]` per D-13 Path A; aggregate_score is SUM across uids
- **Function** `build_search_filename` — `genizah-search-{ISO timestamp with ms}_{counter}.json`
- **Function** `build_parallels_filename` — `genizah-parallels-{ISO timestamp with ms}_{counter}.json`

**Private helpers (single source of truth):**
- **Function** `_serialize_item` — THE per-item shape; emits `{uid, locator: {sys_id, volume_ie, p_num}, score, shelfmark, title, library: {code, name}, domains: [...], dating, snippet, excerpt, match_terms: [...], image_url}`. Both top-level functions reach into this — `serialize_parallels_payload` via `_to_parallels_envelope_item` which adds `matches: [...]` on top. `tests/test_search_serializer.py::test_serializers_share_serialize_item` enforces structurally via `dir()` introspection (no `_serialize_search_item` / `_serialize_parallels_item` shadows allowed)
- **Function** `_extract_match_terms` — D-03 dedup-in-order from `*term*` markers
- **Function** `page_image_route` — `(url, provider)` of a page's image for the public API (/api/search `image_url`, /api/browse `image.url`), by the plain record pages' rules: NLI's route at the page's place with `suffix` for a later volume, Manchester's offset by the earlier volumes' pages (`canvas_offset`, as Browse; the Puzzle uses it too, and None when an earlier volume has no page count), `(None, None)` for `PAGE_IMAGE_NO_NLI_LIBRARIES`, an unknown Manchester offset or a volume the map does not list; never from the page's FL id
- **Function** `_build_image_url` — a search hit's `image_url`: `page_image_route` in the volume its locator's IE names (`_volume_of`, the volume map)
- **Function** `_build_pgp_subset` — /api/browse's `metadata.pgp`: languages as names (`shared/document_service.py::split_pgp_languages`; until 2026-11-29 single letters), and `fragments`, the PGP document's fragments in PGP's order (several: a join); a `pgp` edition's `edition.fragments` are its own document's (`web/search_api.py::_edition_fragments`). Tests: `tests/test_browse_pgp_group.py`
- **Function** `_build_browse_image` — /api/browse's `image` block; `image.url` is `page_image_route` in the page's volume (`_browse_volume`)
- **Function** `_safe_library_name` — graceful-degrade lookup via `genizah_core.get_library_display`
- **Function** `_safe_fjms_lookups` — graceful FJMS singleton consumer; **does NOT call .close()** (HIGH-05; close is reserved for `reset_fjms_service()`)
- **Function** `_group_parallels_by_sys_id`, `_to_parallels_envelope_item` — D-13 Path A grouping; per Plan 05 smoke-check fixes (commits `c24fcc48`, `327aea31`): rep-field mapping uses `synth['snippet']` / `synth['full_text']` so parallels items get populated `snippet`/`excerpt`/`match_terms`, AND group-level dedup keyed on `(chunk_index, manuscript_snippet)` collapses cross-uid duplicates that NLI's multi-uid cataloging emits (e.g. Karaite prayer books with multiple Alma uids on one sys_id) — highest-scoring entry wins, matches[] then sorted by `chunk_index` ascending for stable output. The `for ch_idx, src_text, score, ms_snippet in item.get('chunk_hits', [])` loop is wrapped in `isinstance(chunk_hits, list)` guard (commit `baf481fb`) so future shape regressions fall back to Path B (single degenerate match) instead of crashing
- **Function** `_filename_timestamp_with_ms`, `_utc_iso_now` — separate concerns: filename ms+counter vs envelope second-resolution

**Companion shape contract in `genizah_core.py` (Plan 02 + Plan 05 smoke-check):**
- Both `lab_composition_search` (lab path, Plan 02 commit `6ebefb71`) AND `search_composition_logic` (standard path, Plan 05 commit `c24fcc48`) now populate per-uid `chunk_hits` as a list-of-tuples `[(chunk_index_0_based, source_chunk_text, match_score, manuscript_snippet), ...]` consumed by `_to_parallels_envelope_item`. The pre-existing int counter on the standard path was renamed `chunk_count` to free the field name (avoid future collisions). Both paths apply per-uid `_chunk_hit_keys` dedup (commit `2e2d2b75`) so the same Tantivy uid does not emit duplicate (chunk_index, ms_snippet) entries when returned from multiple segments. Search results in `search_text_tantivy` (genizah_core.py:7542 + :7559) now record the `score` variable into the result dict so JSON exports carry the Tantivy relevance score (was always 0.0 prior to commit `2e2d2b75`).

Imported by `web/api.py` handlers `GET /api/export/json` (Line ~1920) and `GET /api/export/parallels/json` (Line ~1957) — both upgraded to `logger.exception` (was `logger.error`) per Plan 05 smoke-check commit `baf481fb` so future serializer crashes surface stack traces in production logs. Future Phase 78 `POST /api/search` and Phase 80 `POST /api/parallels` inherit the same envelope/item shape via the same imports.


---

# v7.9 Decomposed Modules

## desktop/__init__.py


## desktop/widgets.py

- **Class** `ActionsHoverWidget` (Line 12)
    - Method `__init__` (Line 13)
    - Method `add_btn` (Line 22)
    - Method `set_buttons_visible` (Line 31)
- **Function** `_format_add_to_list_label` (Line 39)
- **Function** `apply_find_highlight` (Line 44)
- **Class** `FindNavigator` — "Find in text": the count ("3/12"), the current match in orange, and the arrows / Enter / Shift+Enter through the matches (Browse by Shelfmark, Manuscript Viewer); `apply_find_highlight` hands an attached view to it.
- **Function** `_get_folio_number_from_shelfmark` (Line 66) — Extract folio number from Oxford-style shelfmarks only.
- **Function** `_get_folio_image_index` (Line 94)
- **Function** `_get_initial_image_index` (Line 122)
- **Class** `ShelfmarkCompleter` (Line 155) — Custom Completer that normalizes input before matching.
    - Method `__init__` (Line 160)
    - Method `normalize` (Line 165)
    - Method `splitPath` (Line 169)
    - Method `pathFromIndex` (Line 172)
    - Method `complete` (Line 176)

## desktop/title_helpers.py

- **Function** `_get_title_svc` (Line 11) — Get or create a cached TranslationService for title lookups.
- **Function** `_truncate_title` (Line 22) — Truncate long title text with ellipsis. Returns (truncated_text, tooltip_or_None).
- **Function** `_is_hebrew_text` (Line 30) — Check if text is purely/nearly Hebrew with negligible English.
- **Function** `_translate_hebrew_date` (Line 43) — Translate Hebrew-numeral dates like 'מאה ט״ו' → '15th century'.
- **Function** `_resolve_display_title` (Line 95) — Resolve the display title using libraries_translations.db if available.
- **Function** `_set_label_with_tooltip` (Line 164) — Set label text with truncation and tooltip for full text.

## desktop/image_loader.py

- **Class** `ImageLoaderThread` — Smart Image Loader: memory, disk cache, then the network; waits for a download of the same image already running; keeps a completed download even when its view moved on
    - Method `__init__`
    - Method `cancel`
    - Method `run`
    - Method `_download_bytes` — Helper to download bytes safely (a leased library session).
- **Function** `cache_path_for(url)` — the disk file of an image: NLI by FL id and width (`FL<id>_v2.jpg` at 2000 px, `FL<id>_w<width>.jpg` otherwise; GS-66), others by URL hash (2026-11-22)
- **Function** `memory_image(url)` — the decoded image when it is in memory (`MEMORY_BUDGET_BYTES`), any thread
- **Function** `is_on_disk(url)`
- **Function** `clear_image_cache()` — every cached file not being downloaded, and the images in memory (the Settings row)
- **Constant** `PRUNER` — the cache's `CachePruner`; a disk read touches the file, a write counts towards the next pass, the first loader schedules the session's pass; `_is_busy(path)` is a claimed download (GS-179)

## desktop/image_cache_prune.py

The image cache's cap (GS-179, 2026-12-06), plain Python. Tests: `tests/test_desktop_image_cache_prune.py`, `tests/test_desktop_image_cache_cap_qt.py`.
- **Function** `prune(cache_dir, max_bytes, is_busy=)` — orphans (`FL<id>.jpg`) and stale writer temporaries go; over the cap the oldest by modification time go down to `TARGET_FRACTION` (90%); busy, recent (`RECENT_SECONDS`) and undeletable files stay; other names are never touched
- **Function** `clear(cache_dir, is_busy=)` — every cache file not busy
- **Function** `configured_max_bytes()` — the app setting `image_cache_max_mb` (`DEFAULT_MAX_MB` 1024; 0 no cap)
- **Class** `CachePruner` — one background pass at a time: `schedule_session_pass` (once, `SESSION_DELAY_SECONDS` after the first load), `note_written` (a tenth of the cap written), a retry `RETRY_SECONDS` later for a pass held back by busy files

## desktop/image_cache_settings.py

- **Function** `image_cache_row(parent, clear=)` — the "Clear image cache" button and its status label in Settings > Data; clears on a worker thread, reports through a queued signal (GS-179)
- **Function** `image_cache_limit_row(parent, load=, save=)` — the cap's spin box below it (`image_cache_max_mb`, 0 = "No limit", up to `LIMIT_MAX_MB`), saved as it changes (2026-12-08); `saved_limit_mb(load)` reads it back, kept in range

## desktop/browse_prefetch.py

Browse's neighbours on the shelf, prepared while the reader looks at a manuscript (2026-11-22).
- **Class** `BrowsePrefetcher` — the manuscripts the window names (the next two the reader's way, then the one behind), one at a time: metadata unless fresh, then the first page's preview and sharp image into the image cache; `schedule(sid)`, `cancel(keep=...)` (a move drops the rest, keeps a job for the manuscript being opened or one of its neighbours), `stop()`

## desktop/startup_work.py

The desktop's startup builds on one thread, one at a time, the restored manuscript first (2026-11-23: about 33 s of Python in six threads had starved the window for 13-21 s).
- **Class** `StartupWork(meta_mgr, searcher)` — `start()`; phase 1 at once: the browse map (`browse_map_ready`), libraries.csv (`MetadataManager.load_catalogue_now`), the Oxford parts (`load_oxford_parts_now`); phase 2 after `open_gate()` (`GenizahGUI.open_startup_gate`: the first enrichment shown, or no Browse restore) or `GATE_TIMEOUT`: the completer's rows (`completer_rows_ready` -> `GenizahGUI._fill_shelfmark_completer`, 5,000 rows a turn), Browse's resolver index (`MetadataManager.prewarm_browse_resolver` -> `_get_shelfmark_index`, now under one lock; `browse_resolver_ready`, which a restored Browse state without a sys_id waits for), `shelfmark_bridge.ensure_alias_index`, `prewarm_shelfmark_search`, `SearchEngine.build_fl_id_index_now`, the file map; `finished`. Phase 2 gives way to searches; the whole runs under `fast_switching()` (`shared/background_work.py`); `gc.freeze()` after each build (`gc_freeze=`). The window starts it when `on_startup_finished` returns (`QTimer.singleShot(0, ...)`), and falls back to `start_background_loading` + `start_fl_id_index_build` if it cannot be made. The window waits through `GenizahGUI._after_startup_step` (the restored Browse page for the browse map, the My Library freshness check for the end)
- **Function** `shelfmark_completer_rows(meta_mgr)` — `(text, key, part_id)`: the catalogue's shelfmarks sorted once each, then the Oxford parts (`GenizahGUI.setup_shelfmark_completer` fills a model from them at once)
Tests: `tests/test_startup_work.py`.

## desktop/result_dialog.py

- **Function** `fit_window_geometry` — Size and position for a top-level window so it fits its screen's usable area; the title bar always stays on screen (2026-09-24).
- **Class** `ResultDialog` (Line 36) — Allow browsing a single search result and its surrounding pages.
    - Method `__init__` (Line 42)
    - Method `fit_on_screen` — Shrink and place the viewer inside a screen; the host calls it before the first show and again right after.
    - Method `init_ui` (Line 73)
    - Method `_toggle_compact_mode` (Line 507) — Toggle between compact and full header mode.
    - Method `navigate_results` (Line 529)
    - Method `open_full_transcription` (Line 535)
    - Method `search_for_parallels` (Line 546)
    - Method `add_current_to_list` (Line 564) — Add the current manuscript to a list.
    - Method `_add_to_puzzle` (Line 588) — Add current result to puzzle canvas (mirrors _browse_add_to_puzzle logic).
    - Method `_rd_search_visual_similarity` (Line 618) — D-10: Show visual similarity dialog from ResultDialog context.
    - Method `_update_add_to_list_button` (Line 667)
    - Method `add_comment` (Line 683) — Open comment dialog for current document.
    - Method `view_corrections` (Line 699) — View corrections for current document.
    - Method `view_comments` (Line 713) — View comments for current document.
    - Method `_rd_view_joins` (Line 725) — View joined fragments for current document.
    - Method `_rd_update_joins_menu` (Line 754) — Update the joins dropdown menu with connected fragments.
    - Method `_rd_on_joins_menu_show` (Line 914) — Called when joins menu is about to show - trigger sync and update.
    - Method `_rd_navigate_to_joined_fragment` (Line 926) — Navigate to a joined fragment within the same results dialog.
    - Method `_rd_load_versions` (Line 931) — Load versions for current document page.
    - Method `_rd_change_version` (Line 965) — Handle version change in ResultDialog.
    - Method `_rd_refresh_versions` (Line 971) — Refresh version list. If select_latest=True, select and load the latest version.
    - Method `_rd_load_version_content` (Line 1184) — Load and display version content.
    - Method `_rd_display_text` (Line 1256) — Display text in the manuscript viewer.
    - Method `_rd_display_pgp_text` (Line 1261) — Display PGP edition/translation text with proper directionality.
    - Method `_on_rd_pgp_loaded` (Line 1272) — Handle PGP sources loaded from background thread.
    - Method `_on_rd_pgp_error` (Line 1337) — Handle PGP source fetch error -- silently fall back to existing behavior.
    - Method `_rd_update_extended_info_with_pgp` (Line 1341) — Rebuild extended info HTML after PGP data arrives late.
    - Method `_rd_build_extended_html` (Line 1360) — Build the full extended info HTML for ResultDialog.
    - Method `_rd_refresh_extended_info` (Line 1565) — Rebuild ResultDialog extended info with current toggle state.
    - Method `_rd_toggle_edit_mode` (Line 1581) — Toggle edit mode in ResultDialog.
    - Method `_rd_exit_edit_mode` (Line 1619) — Exit edit mode.
    - Method `_rd_on_text_changed` (Line 1638) — Handle text changes in edit mode.
    - Method `_rd_cancel_edit` (Line 1667) — Cancel edit mode and restore original text.
    - Method `_rd_save_correction` (Line 1673) — Save correction from ResultDialog.
    - Method `_refresh_find_highlights` (Line 1781)
    - Method `_apply_source_highlights` (Line 1784)
    - Method `open_external_link` (Line 1798)
    - Method `_htmlify` (Line 1806)
    - Method `_apply_manual_highlights_to_text` (Line 1812)
    - Method `load_result_by_index` (Line 1834)
    - Method `_preload_next_result` (Line 1924)
    - Method `load_by_shelfmark` (Line 1940) — Load a document by shelfmark within the same dialog.
    - Method `load_page` (Line 1999)
    - Method `_update_rd_domain_label` (Line 2135) — Update domain info label and printed badge for the current result in ResultDialog.
    - Method `apply_metadata` (Line 2212)
    - Method `toggle_extended_info` (Line 2232)
    - Method `_on_rd_ext_link_clicked` (Line 2243) — Handle clicks on links in ResultDialog extended info.
    - Method `_rd_toggle_translations` (Line 2279) — Toggle show_translations from ResultDialog toolbar button.
    - Method `_rd_refresh_title` (Line 2316) — Refresh the ResultDialog title label based on current translation toggle.
    - Method `_rd_auto_translate_all` (Line 2328) — Auto-fire translations for all translatable fields that aren't cached yet.
    - Method `_show_rd_fjms_bib` (Line 2389) — Open FJMS bibliography dialog from ResultDialog.
    - Method `_show_rd_nli_bib` (Line 2403) — Open NLI bibliography dialog from ResultDialog.
    - Method `_show_rd_catalog` (Line 2417) — Open FJMS catalog records dialog from reading desk (lazy fetch).
    - Method `_show_rd_measurements` (Line 2441) — Open measurements dialog from reading desk (lazy fetch on first click).
    - Method `toggle_external_viewer` (Line 2465)
    - Method `on_enriched_data_loaded` (Line 2470)
    - Method `sync_external_view` (Line 2679)
    - Method `on_metadata_loaded` (Line 2697)
    - Method `_wait_or_terminate_thread` (Line 2703) — Wait for a QThread to finish; terminate as last resort.
    - Method `cancel_image_thread` (Line 2711)
    - Method `fetch_image` (Line 2719)
    - Method `_on_thumb_resolved` (Line 2746)
    - Method `start_download` (Line 2754)
    - Method `on_img_loaded` (Line 2770)
    - Method `on_img_failed` (Line 2776)
    - Method `closeEvent` (Line 2780)
    - Method `open_catalog` (Line 2808)
    - Method `open_viewer` (Line 2811)

## desktop/shelfmark_picker.py

- **Function** `pick_shelfmark_option(parent, options)` — the numbered "Multiple shelfmarks found" picker (from `browse_load`), shared by the Puzzle add box, the Joins dialog's fragment B and Share a Discovery; `None` = cancelled.

## desktop/search_scope.py

Focus Search, one scope per tab (GS-13): the Search and Composition tabs each have their own pre-search filters, the manuscripts they allow and the state of the lookup that computes them. No Qt; the main window does the UI work.

- **Class** `SearchScope` — `filters`, `restrict_sys_ids` (None = every manuscript), `error` (#17), `lookup_gen` / `lookup_pending` (K-14), `rerun` / `rerun_custom_text` (a run waiting for the lookup), `worker`.
    - Methods `has_filters`, `cancel_rerun`, `supersede`, `begin_lookup`, `lookup_failed`, `clear` (New).
- **Function** `scope_of(window, tab)` — the tab's scope, made on first use (works on windows built without `__init__` and on test hosts).
- **Function** `scope_property(tab, field)` — `GenizahGUI.pre_search_filters` / `pre_search_restrict_sys_ids` (Search) and their `comp_` twins (Composition).
- **Function** `tab_for_index(index)` — 0 Search, 1 Composition (the catalogue hand-off).

## desktop/regex_switch.py

The Search tab's choice of syntax, Standard or Regex, at the start of the Advanced row (2026-12-09; the website's: `web/pages/search_advanced_row.py`). Regex is the Advanced mode with Regex chosen: the mode list keeps its row (`MODE_INDEX_REGEX`, the engine mode 'Regex') hidden (`ModeCombo.hide_index`), so saved indices, the history, Settings' start mode and the old sign `/` still choose it, and the list then reads `shared/option_help.py::REGEX_CHOICE`. Under Advanced, the open list has smaller lines naming the modes it took the place of, one a line (`ModeCombo.set_caption` in `desktop/catalog_search.py`, `shared/option_help.py::advanced_caption`): its `_CaptionDelegate` has the combo's own delegate draw the row's background once and then the name and each line as rows of their own, so they start where the names start, in both directions, and a highlighted row is one piece; `ModeCombo.showPopup` widens the popup by as much as a line is wider than the widest name (Qt, in the app's Fusion style, sizes it to the names alone), away from the combo's edge and kept on the screen. Tests: `tests/test_regex_switch_desktop_qt.py`.

- **Class** `SyntaxChoice(layout, combo, open_help)` — Standard and Regex (`QRadioButton`s in one `QButtonGroup`), each with its "?" (`shared/option_help.py` entries `standard_syntax`, the signs, and `regex`, the guide; `desktop/option_help.py::wrap`, so each tooltip is that "?"'s lead), and a divider, inserted at the start of the Advanced row's layout (`GenizahGUI.syntax_choice`). `sync(index)`: the choice follows the list (Regex chosen in Regex); with Regex chosen, the rest of the row (the four switches and their "?") hides, as they act on words; returns whether the row shows (Advanced and Regex).
- **Function** `advanced_row_shown(gui, index)` — `GenizahGUI._on_search_mode_changed`'s call: `sync` once the choice exists; returns whether the Advanced row shows.

## desktop/variant_choice.py

The Search tab's Fuzzy, chosen inside Variants (2026-12-09; the website's: `web/pages/search_variant_choice.py`). `FuzzyChoice` hides the mode list's Fuzzy row (`MODE_INDEX_FUZZY`, the engine mode 'fuzzy'; `ModeCombo.hide_index`), so saved indices, the history, a Fuzzy start mode saved before 12.0 and the sign `~` still choose it, and the list then reads `shared/option_help.py::FUZZY_CHOICE`; it puts the line "Includes Fuzzy (~)" under Variants (`ModeCombo.set_caption`) and a divider above Title (`ModeCombo.set_divider_before`, drawn by `_CaptionDelegate`), and adds the checkable **~ Fuzzy** after the level buttons (or the slider), before the row's "?". A level chosen, or the slider moved, leaves Fuzzy for Variants; Variants chosen in the list opens Fuzzy only when Settings' variant default is Fuzzy. `show_level` checks the level's button (none for a slider's count between levels, none in Fuzzy): the history and a restored session restore the level through `_set_variant_preset`. `DEFAULT_LEVEL` (30, Basic) is the level a session starts with. Tests: `tests/test_fuzzy_choice_desktop_qt.py`, `tests/test_settings_search_defaults_qt.py`.

## desktop/search_row1.py

The Search tab's first row in PGP Tags mode: the text controls hide and the mode list stays, with its "?" (the row holds `desktop/option_help.py::wrap`'s box, not the list itself).

- **Function** `show_for_tags(row, mode_list, tags, hidden)` — hides (`tags`) every row widget other than the list or the box holding it, or shows again exactly what it hid; returns what to pass next time (`GenizahGUI._show_row1_for_tags`).
- **Function** `show_mode_extras(index, gap_field, tabular_button)` — the Gap field only in the modes that read the gap (`shared/search_engine.py::MODES_WITHOUT_GAP`), the Tabular Search button only in the modes that search the text, Regex aside (`MODES_WITHOUT_TABULAR`: not Title, Shelfmark, Catalog or PGP Tags, nor Regex, the Advanced mode's Regex switch); called after `show_for_tags` (`GenizahGUI._on_search_mode_changed`).
- **Function** `keep_mode_list_in_place(row, mode_list, query, widgets)` — what a mode shows or hides (the refine badge, the Gap, Tabular Search, the Transcriptions) moves before the mode list, the list takes the width of its longest name (hidden ones too), and a stretch takes the query's room when PGP Tags hides it, so the list, Search and the buttons after them keep their place in every mode; `show_for_tags` keeps the room of what follows the list (`GenizahGUI` row 1).
- **Function** `tabular_search_button(tr, choose_responsa, open_builder)` — the Tabular Search button beside the mode list: switches to Responsa, then opens the builder (`GenizahGUI.btn_query_builder`).

## desktop/search_run.py

The search workers of the Search and Composition tabs: Stop, New, a new run and Close never wait for them and never terminate them (GS-14, owner rulings "detach" and D7). The Search worker stays in `GenizahGUI.search_thread`, the Composition scan in `comp_thread` and its grouping in `group_thread`; this module holds the stopped ones until they end.

- **Class** `SearchRun(signals)` — `stopping` (stopped workers still finishing), `tags` (held workers with a tag).
    - Method `stop(current)` — Stop: asked to stop (`request_cancel()`, or `requestInterruption()` for `GroupingThread`), held until it ends; its partial results still arrive.
    - Method `discard(current, tag=None)` — New, Close, a new run: also disconnects `signals`; a worker already held is not stopped twice. `tag='passage'` marks a letter-level scan a close still waits for.
    - Method `can_start(current)` — a new run may start while at most one older worker is still finishing (`GenizahGUI._free_search_slot`, `_drain_previous_worker`, `start_grouping`).
    - Method `running(current=None, tag=None)` — every worker still running (`GenizahGUI._index_readers_busy`), or the held ones with `tag` (`_passage_workers_busy`).
- **Function** `search_run_of(window)` — the Search tab's SearchRun (`RESULT_SIGNALS`), made on first use.
- **Function** `comp_run_of(window)` — the Composition tab's (`COMP_SIGNALS`: progress, status, finished, error), made on first use.

## desktop/result_view.py

Which Search results the filters and exclusions keep, decided over the whole result list, not the rows loaded so far (GS-9). No Qt: `GenizahGUI._result_rules` gathers the window's state, and `GenizahGUI._result_text` supplies the cell texts the column filters read.

- **Class** `ResultRules` — exclusions, column filters (`SHELF`, `LIBRARY`, `TITLE`, `SNIPPET`, `DOMAIN`), list, domain, printed, post-search criteria, LOCAL, "Only results with all terms".
- **Class** `ResultView(results, rules, sid_of, text_of)` — `shown` (one verdict per result), `count`, `excluded`; `remaining_after(cursor)` ("Load more"), `shown_after(cursor)` (export), `shows_position(i)`.
- **Class** `TextCache` — the column texts of one list, computed once; `forget(sid)` when its metadata arrives, `forget_column(TITLE)` when the translations setting changes.
- **Function** `text_matches(text, rule)` — a column filter's verdict; a text not known yet (None) passes until its metadata is fetched.
- **Function** `result_cells(res, meta_mgr, local_filepath)` — sid, shelfmark, title, library and LOCAL details as the table row shows them (`GenizahGUI.load_next_batch` builds its cells from it).
- **Function** `column_text(cells, kind, fetched, unknown, resolve_title)`, `column_filters_of(filters, kinds)`, `passes(...)`, `result_key(res)`.
- In `genizah_app.py`: `load_next_batch` draws the next kept results (`results_loaded` is the position in `last_results` up to which every kept one has a row; `RESULT_POSITION_ROLE` on the System ID item); `_apply_results_table_filters` hides or shows the loaded rows and draws again from the top (`_rerender_results`, ticks kept) when a loosened filter lets in a result passed over; `_schedule_results_refilter` runs one pass per burst of metadata; `_results_to_export` is what Export writes.

## desktop/search_export.py

The Search tab's Export over the whole result list (GS-9 part 2). `GenizahGUI.export_results` takes a snapshot (`_search_export_job`), builds the file's bytes with the module-level `genizah_app._build_search_export`, on a worker above `EXPORT_IN_BACKGROUND` (2,000) rows, and saves it on the window's thread (`_finish_search_export`, through `desktop/export_save.py`); the saved message says how many rows were written.

- **Class** `ExportJob` — everything the file needs, read from the window at one moment (results, shelfmark/title/library per manuscript, query, mode, gap, Lab Mode, credit, LOCAL paths, transcriptions, printed, domains, the cut-off mark, the index's page-text reader); `tracker(progress, cancelled)` reports progress every `PROGRESS_EVERY` rows and raises `ExportCancelled` on Cancel.
- **Class** `ExportThread(build, job)` — `progress_signal`, `done_signal(bytes)`, `error_signal`, `cancelled_signal`; `request_cancel()`. `GenizahGUI._index_readers_busy` lists `'export'` while one runs.
- **Function** `export_order(results, key, descending)` — the whole list in the table's column sort (owner ruling D4; stable, as Qt's is). `GenizahGUI._results_to_export` uses it while the table is sorted by Shelfmark, System ID, Library, Title or Domain.

## desktop/dialogs_filter.py

- **Class** `ExcludeDialog` (Line 21) — Collect system IDs or shelfmarks that should be excluded from searches. "From the shelf" (shelf picker PR 4; `purpose=`, `shelf_service=`, `shelf_store=`, passed by `genizah_app.py::open_exclude_dialog` per surface: `search_exclude` / `composition_exclude`): "Pick from the shelf" while the tree is served, and the shelf's sources listed above the tabs with Remove (shown without the tree too). The picker's confirm stages one `shelf_exclusion_source` of the picked ids (`_take_from_shelf`, corpus ids only, answering `STAGED`); shelf sources are never written into the text editor (its Apply reads the shelfmark column again through the shelf map) and `get_exclusion_sources()` returns them with either tab's sources; `done(Accepted)` consumes the staged ids from the pending choice (not those chosen again during the confirm, `_note_chosen_again`), any other close keeps it. Clear All also clears the From List selection and the shelf's sources; an edit after Resolve forgets the resolution (`_forget_resolution`), so Apply reads the editor again.
    - Method `__init__` (Line 23)
    - Method `_clear_all` (Line 175) — Clear all entries from the editor and accept (removes all exclusions).
    - Method `_load_list_to_editor` (Line 191) — Load selected list items into the editor tab (sys_ids + shelfmarks).
    - Method `_resolve_and_show_report` (Line 225) — Resolve shelfmarks from the text areas and show resolution report table.
    - Method `get_exclusion_sources` (Line 261) — Return ExclusionSource objects from the active tab.
    - Method `eventFilter` (Line 327)
    - Method `_split_existing_entries` (Line 346)
    - Method `_on_sys_text_changed` (Line 360)
    - Method `_on_shelf_text_changed` (Line 365)
    - Method `_sync_from_sys` (Line 370)
    - Method `_sync_from_shelf` (Line 379)
    - Method `resizeEvent` (Line 388)
    - Method `_get_lines` (Line 393)
    - Method `_set_titles` (Line 396)
    - Method `_refresh_title_display` (Line 400)
    - Method `_resolve_shelves_from_sys` (Line 409)
    - Method `_resolve_titles_from_sys` (Line 423)
    - Method `_ensure_shelf_map` (Line 437)
    - Method `_add_shelf_map` (Line 448)
    - Method `_resolve_sys_from_shelves` (Line 453)
    - Method `_normalize_shelfmark` (Line 461)
    - Method `load_file` (Line 470)
    - Method `get_entries_text` (Line 507)
- **Class** `DomainFilterDialog` (Line 533) — Hierarchical domain filter dialog with checkboxes and type-ahead search.
    - Method `__init__` (Line 540)
    - Method `_populate_tree` (Line 593) — Populate tree with domains from current search results only.
    - Method `_filter_tree` (Line 671) — Filter tree items by search text.
    - Method `_handle_item_changed` (Line 701) — Handle checkbox state changes with parent-child propagation.
    - Method `_check_all` (Line 722) — Check all items (no filtering).
    - Method `_uncheck_all` (Line 737) — Uncheck all items (exclude all domains).
    - Method `_restore_exclusions` (Line 752) — Restore previously excluded domains by unchecking them.
    - Method `get_excluded_domains` (Line 779) — Return set of excluded (unchecked) domain names.
    - Method `_update_summary` (Line 803) — Update exclusion summary label.
- **Class** `PreSearchFilterDialog` (Line 818) — Pre-search filter dialog with multi-select domain, author, work, date range,
    - Method `__init__` (Line 826)
    - Method `_check_list_item` (Line 1117) — Check/uncheck a QListWidget item by its data value.
    - Method `_check_tree_item` (Line 1126) — Check/uncheck a QTreeWidget item by its data value (searches all levels).
    - Method `_get_checked_items` (Line 1142) — Return list of data values for all checked items.
    - Method `_get_checked_tree_items` (Line 1154) — Return list of data values for all checked leaf/child items in a QTreeWidget (up to 3 levels).
    - Method `_populate_domains` (Line 1184) — Populate domain tree with hierarchy from FJMS.
    - Method `_populate_authors` (Line 1241) — Populate author dropdown, optionally filtered by first selected domain.
    - Method `_populate_works` (Line 1271) — Populate work dropdown, optionally filtered by domain and author.
    - Method `_filter_domain_list` (Line 1302) — Filter domain tree items by search text.
    - Method `_on_domain_tree_changed` (Line 1318) — Handle domain tree checkbox with parent-child propagation.
    - Method `_on_domain_changed` (Line 1335) — When domain selection changes, re-populate authors and works.
    - Method `_on_author_selected` (Line 1342) — Handle author dropdown selection — add to selected list.
    - Method `_on_work_selected` (Line 1352) — Handle work dropdown selection — add to selected list.
    - Method `_on_author_changed` (Line 1362) — When author selection changes, re-populate works.
    - Method `_on_filter_changed` (Line 1368) — Any filter changed -- update count and chip bar.
    - Method `_add_text_term` (Line 1373) — Add a text filter term from the input.
    - Method `_remove_text_term` (Line 1385) — Remove a text filter term.
    - Method `_make_chip` (Line 1392) — Create a removable chip button (dark-mode aware).
    - Method `_rebuild_dialog_chips` (Line 1420) — Rebuild unified chip bar showing all active filters.
    - Method `_get_current_filter_dict` (Line 1516) — Build filter dict from current dialog state.
    - Method `_get_measurement_filters` (Line 1550) — Extract measurement filter values from dialog spin boxes and checkboxes.
    - Method `_get_display_name` (Line 1578) — Get display name (without count) from data map.
    - Method `_update_count` (Line 1583) — Recompute manuscript count in background thread.
    - Method `_on_count_finished` (Line 1597) — Handle count worker result.
    - Method `_clear_all` (Line 1610) — Reset all filter controls to default.
    - Method `get_filters` (Line 1650) — Return the current filter state dict.
    - Method `get_restrict_sys_ids` (Line 1654) — Return the computed restrict_sys_ids set (or None).

## desktop/dialogs_scholarly.py

- **Class** `FjmsBibliographyDialog` (Line 13) — FJMS bibliography dialog with structured table.
    - Method `__init__` (Line 16)
    - Method `_filter_rows` (Line 125)
    - Method `_safe` (Line 162) — Return stripped string or empty string for None/placeholder values.
    - Method `_on_row_selected` (Line 167)
- **Class** `FjmsCatalogDialog` (Line 213) — Dialog showing FJMS catalog records with multi-team scholarly descriptions.
    - Method `__init__` (Line 222)
    - Method `_on_anchor_clicked` (Line 259) — Handle anchor clicks: toggle translation or open external links.
    - Method `_build_html` (Line 272) — Build HTML table mirroring FIST Cataloging Data Details view.
    - Method `_section_row` (Line 836) — Build a section header row.
    - Method `_field_row` (Line 844) — Build a field row: label + value columns. RTL: values first, label last.
    - Method `_field_category_row` (Line 862) — Build a row for a specific FieldCategory from catalog_fields.
    - Method `_fmt_num` (Line 881) — Format a numeric value for size display, removing trailing .0.
    - Method `_fmt_int` (Line 891) — Format a numeric value as integer (2.0 → '2').
- **Class** `FjmsMeasurementsDialog` (Line 901) — Dialog showing physical measurements for a manuscript.
    - Method `__init__` (Line 908)
    - Method `_build_html` (Line 942) — Build HTML content for the measurements dialog.
- **Class** `NliBibliographyDialog` (Line 1146) — NLI bibliography dialog with MARC 581 reference strings.
    - Method `__init__` (Line 1149)
    - Method `_filter_rows` (Line 1257)
    - Method `_on_row_selected` (Line 1288)

## desktop/viewers.py

- **Function** `_make_scrollable_row` (Line 28) — Wrap a QHBoxLayout in a horizontal QScrollArea so it can shrink freely in a splitter.
- **Function** `_generate_oxford_dynamic_url` (Line 45) — Generate dynamic Oxford image URL for a folio not in the database.
- **Class** `ZoomableScrollArea` (Line 70) — A GraphicsView that supports hand-panning and wheel-zooming.
    - Method `__init__` (Line 72)
    - Method `_show_image_context_menu` (Line 113) — Show context menu with Copy/Save options for the displayed image.
    - Method `_copy_image` (Line 126) — Copy current image (with rotation) to clipboard.
    - Method `_save_image` (Line 132) — Save current image (with rotation) to file.
    - Method `_get_rotated_pixmap` (Line 143) — Return the current pixmap with adjustments and rotation applied (for export).
    - Method `set_image` (Line 155)
    - Method `set_status_message` (Line 198)
    - Method `_update_text_pos` (Line 206)
    - Method `set_rotation` (Line 217) — Set absolute rotation (degrees clockwise) and update view.
    - Method `rotate_view` (Line 222) — Add degrees to current rotation and update.
    - Method `wheelEvent` (Line 227)
    - Method `zoom_in` (Line 239)
    - Method `zoom_out` (Line 243)
    - Method `_apply_zoom` (Line 247)
    - Method `resizeEvent` (Line 259)
    - Method `_apply_fit_to_viewport` (Line 266)
    - Method `set_adjustments` (Line 275) — Update image adjustment values and schedule a filter update.
    - Method `_schedule_filter_update` (Line 283) — Debounce filter updates to 100ms for performance on large images.
    - Method `_build_lut` (Line 295) — Build a 256-entry lookup table for brightness/contrast/gamma/invert.
    - Method `_apply_display_filters` (Line 314) — Apply brightness/contrast/gamma/invert to display via LUT on pixels.
    - Method `_apply_adjustments_to_pixmap` (Line 351) — Apply current adjustments to a pixmap and return the result. Used for export.
    - Method `reset_adjustments` (Line 378) — Reset all image adjustments to defaults.
- **Class** `FullscreenImageWindow` (Line 390) — Borderless fullscreen window for manuscript image viewing.
    - Method `__init__` (Line 402)
    - Method `_adjust_rotation` (Line 581)
    - Method `_update_page_label` (Line 585)
    - Method `set_image` (Line 594) — Update the displayed image (called when page changes).
    - Method `keyPressEvent` (Line 607)
    - Method `showFullScreen` (Line 618)
- **Class** `ManuscriptViewerWidget` (Line 625) — Reusable widget for displaying manuscript images with navigation.
    - Method `__init__` (Line 629)
    - Method `init_ui` (Line 649)
    - Method `_detect_external_provider` (Line 815)
    - Method `set_image_by_fl_id` (Line 842)
    - Method `load_images` (Line 859)
    - Method `_on_source_changed` (Line 979)
    - Method `_resolve_url` (Line 994)
    - Method `_retire_thread` (Line 999) — Move a canceled QThread to the in-flight list so it stays alive until finished.
    - Method `_cleanup_inflight` (Line 1015) — Remove a finished thread from the in-flight list and schedule deletion.
    - Method `_preload` (Line 1023)
    - Method `_wait_or_terminate` (Line 1036) — Wait for a QThread to finish; terminate as last resort to prevent destroyed-while-running.
    - Method `stop_threads` (Line 1044) — Stop all running image loading threads. Call before destroying widget.
    - Method `_on_thumbnail_ready` (Line 1062) — Handle thumbnail loaded signal - only display if still on same page and same load generation.
    - Method `_load_thumbnail_async` (Line 1070) — Load thumbnail asynchronously for quick display while full image loads.
    - Method `set_page` (Line 1100)
    - Method `_execute_set_page` (Line 1120) — Actually load the image after debounce settles.
    - Method `display_image` (Line 1167)
    - Method `open_external` (Line 1180)
    - Method `_open_ktiv_viewer` (Line 1188) — Open the NLI KTIV manuscript viewer at the current page.
    - Method `_open_fullscreen` (Line 1201) — Open current image in fullscreen window.
    - Method `_on_fullscreen_page_change` (Line 1211) — Handle page navigation from fullscreen window.
    - Method `_sync_fullscreen_image` (Line 1218) — Push current image to the fullscreen window if open.
    - Method `adjust_rotation` (Line 1225) — Adjust rotation via slider to keep controls in sync.

## desktop/puzzle.py

- **Method** `PuzzleCanvasWindow.start_new_with` — the Reading Desk's "New Puzzle": after the window's own question about the canvas, a new puzzle with each desk fragment added at its first folio; False when cancelled or the save fails (2026-11-22)

- **Function** `_label_buttons` (Line 43)
- **Function** `_ask` (Line 50) — QMessageBox.question with translated button labels.
- **Function** `_notify` (Line 71) — QMessageBox.information/.warning (`kind` is 'information' or
- **Class** `PuzzleFragmentItem` (Line 84) — A positioned fragment image on the puzzle canvas.
    - Method `__init__` (Line 100)
    - Method `_pixmap_rect` (Line 128) — The actual pixmap bounding rect (without handle margin).
    - Method `_handle_points` (Line 132) — Return dict of handle_id -> QPointF center positions.
    - Method `_hit_handle` (Line 143) — Return handle id under pos using wide border zones.
    - Method `_apply_flip` (Line 188) — Apply horizontal/vertical flip via QTransform.
    - Method `flip_horizontal` (Line 200)
    - Method `flip_vertical` (Line 204)
    - Method `_is_crop_mode` (Line 210) — Check if crop mode is active (set by PuzzleCanvasWindow).
    - Method `mousePressEvent` (Line 214)
    - Method `mouseMoveEvent` (Line 254)
    - Method `mouseReleaseEvent` (Line 347)
    - Method `hoverMoveEvent` (Line 390)
    - Method `hoverLeaveEvent` (Line 406)
    - Method `adjust_scale_from_wheel` (Line 412) — Resize fragment from a wheel delta (called by PuzzleCanvasView).
    - Method `wheelEvent` (Line 420)
    - Method `boundingRect` (Line 427) — Always include handle margin so Qt repaints handle areas on move.
    - Method `paint` (Line 433)
    - Method `update_pixmap` (Line 486) — Replace displayed image (e.g. folio nav or threshold change).
    - Method `shape` (Line 513)
- **Class** `PuzzleCanvasView` (Line 519) — A QGraphicsView hosting PuzzleFragmentItem instances.
    - Method `__init__` (Line 525)
    - Method `cycle_background` (Line 561) — Cycle to the next background mode.
    - Method `set_checkerboard` (Line 567) — Legacy toggle -- switches between dark gray and checkerboard.
    - Method `drawBackground` (Line 572)
    - Method `mousePressEvent` (Line 608)
    - Method `mouseMoveEvent` (Line 623)
    - Method `mouseReleaseEvent` (Line 637)
    - Method `wheelEvent` (Line 647)
    - Method `get_fragment_items` (Line 670) — Return all PuzzleFragmentItem instances on the scene.
    - Method `get_selected_fragments` (Line 674) — Return selected PuzzleFragmentItem instances.
- **Class** `PuzzleExportThread` (Line 679) — Compose and save a puzzle PNG without blocking the desktop UI.
    - Method `__init__` (Line 687)
    - Method `run` (Line 694)
- **Class** `PuzzlePublishThread` (Line 729) — Worker thread for publish/unpublish operations.
    - Method `__init__` (Line 733)
    - Method `run` (Line 740)
- **Class** `PuzzleCanvasWindow` (Line 751) — Standalone puzzle workspace for assembling fragment images.
    - Method `__init__` (Line 759)
    - Method `add_fragment` (Line 1140) — Add a fragment to the puzzle canvas. Starts async image load.
    - Method `_start_image_load` (Line 1203) — Start the one image request `item_key` now waits for.
    - Method `_drop_request` (Line 1222) — Forget the pending image request for `item_key`, if any: its result
    - Method `_take_request` (Line 1234) — True when `req` is the request `item_key` waits for; it is then
    - Method `_load_step_done` (Line 1243) — One key of the open join's load has its answer. The load ends when
    - Method `_on_add_shelfmark` (Line 1262) — Handle shelfmark entry: resolve sys_id, then async fl_id resolution.
    - Method `_start_meta_resolve` (Line 1295) — Resolve a manuscript's folios in the background, then add its first
    - Method `_show_add_from_list` (Line 1308) — Show picker to add fragments from a personal list.
    - Method `_show_add_from_joins` (Line 1371) — Show connected fragments for the selected fragment and add them.
    - Method `_on_meta_resolved` (Line 1461) — Callback from PuzzleMetaLoaderThread -- cache folio list and add first folio.
    - Method `_on_meta_failed` (Line 1478) — Callback from PuzzleMetaLoaderThread -- show error.
    - Method `_on_image_loaded` (Line 1491) — Called when PuzzleImageLoaderThread finishes -- create or update item.
    - Method `_fit_all_fragments` (Line 1560) — Fit view to show all fragments with some padding.
    - Method `_on_image_failed` (Line 1574) — Called when PuzzleImageLoaderThread fails.
    - Method `_on_selection_changed` (Line 1598) — Update toolbar to reflect current selection.
    - Method `_flip_selected_h` (Line 1639)
    - Method `_flip_selected_v` (Line 1643)
    - Method `_cycle_bg` (Line 1647) — Cycle to next background mode and show name in status bar.
    - Method `_rotate_selected` (Line 1660) — Rotate selected fragments by given degrees.
    - Method `_has_blue_mat` (Line 1668) — Check if a PuzzleFragment is likely from a library with blue conservation mat.
    - Method `_flip_recto_verso` (Line 1682) — Flip selected fragment(s) to show recto/verso -- navigates to next/prev folio.
    - Method `_retarget_flipped` (Line 1721) — Point `pf` at the other side (the flip buttons); returns the
    - Method `_retarget_navigated` (Line 1733) — Point `pf` at another folio (the < > buttons); returns the loader
    - Method `_rekey_items` (Line 1740) — Move canvas items to other folios as one batch.
    - Method `_flip_entire_puzzle` (Line 1786) — Flip ALL fragments -- shows the other side of the joined page.
    - Method `_toggle_crop_mode` (Line 1852) — Enter/exit crop mode. In crop mode, drag edges of selected fragment to trim.
    - Method `_crop_edge` (Line 1875) — Crop a specific edge from selected fragment.
    - Method `_revert_crop` (Line 1908) — Revert selected fragments to original uncropped image.
    - Method `_nudge_threshold` (Line 1931) — Increment/decrement threshold by delta, then apply.
    - Method `_on_threshold_changed` (Line 1937) — Re-fetch images with new threshold for selected fragments.
    - Method `_nudge_scale` (Line 1948) — Increment/decrement scale by delta percent.
    - Method `_on_scale_changed` (Line 1953) — Update scale for selected fragments proportionally.
    - Method `_navigate_folio` (Line 1984) — Navigate folio prev/next for selected fragments.
    - Method `_change_z_order` (Line 2024) — Move selected fragment one layer up (+1) or down (-1).
    - Method `_delete_selected` (Line 2034) — Remove selected fragments from the canvas (the Delete key, the
    - Method `_undo_last_delete` (Line 2067) — Put back what the last Delete removed (one level).
    - Method `_on_undo_shortcut` (Line 2090)
    - Method `_canvas_keys_have_focus` (Line 2094) — True when Delete and Ctrl+Z belong to the canvas: focus is on the
    - Method `_refresh_fragment_combo` (Line 2111) — Rebuild the fragment dropdown from current items.
    - Method `_browse_selected_fragment` (Line 2122) — Open the selected fragment in the browse tab.
    - Method `_on_fragment_combo_changed` (Line 2139) — Select the fragment chosen in the dropdown.
    - Method `_on_canvas_context_menu` (Line 2151) — Show right-click context menu on fragment items.
    - Method `_refresh_docs_list` (Line 2215) — Refresh the saved documents list in the side panel.
    - Method `_on_doc_list_clicked` (Line 2249) — Load a document when clicked in the side panel.
    - Method `_load_document` (Line 2256) — Load a PuzzleDocument onto the canvas, replacing current content.
    - Method `_spawn_meta_loader` (Line 2318) — Spawn a PuzzleMetaLoaderThread to fetch folio lists for a sys_id.
    - Method `_on_meta_ready_for_load` (Line 2326) — Handle meta_ready from folio list rebuild during document load.
    - Method `_on_save_join` (Line 2332) — Save the current puzzle as a join document (new or update).
    - Method `_show_saved_status` (Line 2420) — The one status line after a successful write, posted last: the
    - Method `_set_details_fields` (Line 2430) — Set the Details title and notes without scheduling an autosave.
    - Method `_build_fragments_list` (Line 2441) — Build list of PuzzleFragment from current canvas items.
    - Method `_fragments_to_store` (Line 2464) — What a write of the open join contains: the canvas, plus, for a
    - Method `_thumbnail_for_save` (Line 2475) — The thumbnail to write with `stored`, or None to keep the stored
    - Method `_write_open_join` (Line 2492) — Write the open saved join. Returns None when nothing was written
    - Method `_has_unsaved_work` (Line 2524) — Work that leaving now would lose: a scratch pad with a fragment on
    - Method `_confirm_leave_current` (Line 2532) — Before the canvas is cleared or replaced: write a pending autosave,
    - Method `_prompting` (Line 2552) — Counts one open leave prompt or Save dialog (see is_prompting).
    - Method `is_prompting` (Line 2560) — True while a leave prompt (New, opening another join, quitting)
    - Method `_on_new_puzzle` (Line 2567) — Clear canvas to a fresh scratch pad.
    - Method `_clear_canvas` (Line 2581) — Remove all fragments from canvas.
    - Method `_on_export_png` (Line 2606) — Export composite PNG in a background thread.
    - Method `_cancel_export_thread` (Line 2674) — Request cancellation of the active export thread.
    - Method `_on_export_progress` (Line 2681) — Update the desktop export progress dialog.
    - Method `_clear_export_ui` (Line 2690) — Close and release the active export UI objects.
    - Method `_on_export_finished` (Line 2702) — Handle successful export completion.
    - Method `_on_export_cancelled` (Line 2707) — Handle user-cancelled export.
    - Method `_on_export_error` (Line 2712) — Handle export failure.
    - Method `_on_publish` (Line 2719) — Toggle publish/unpublish for current puzzle join.
    - Method `_run_publish_worker` (Line 2755) — Run publish/unpublish on a worker thread to avoid freezing UI.
    - Method `_on_publish_finished` (Line 2798) — Handle publish/unpublish completion on main thread.
    - Method `_check_publish_state` (Line 2825) — Check if current doc is published and update button state.
    - Method `_on_doc_context_menu` (Line 2841) — Show context menu on right-click in document list.
    - Method `_delete_document` (Line 2856) — Delete a saved join document with confirmation.
    - Method `_rename_document` (Line 2890) — Rename a saved join document.
    - Method `_on_title_changed` (Line 2921) — Handle title edit finished -- auto-save if editing a saved document.
    - Method `_on_notes_changed` (Line 2927) — Handle notes text changed -- auto-save if editing a saved document.
    - Method `_on_scene_changed` (Line 2933) — Handle scene.changed signal -- debounce and trigger auto-save for saved documents.
    - Method `_schedule_auto_save` (Line 2938) — Schedule a debounced auto-save (1.5s) of the open saved join. A
    - Method `_auto_save` (Line 2945) — Write the open saved join (the timer's slot). Returns False only
    - Method `_flush_auto_save` (Line 2969) — Write a pending autosave now, before the canvas is cleared,
    - Method `_mark_save_failed` (Line 2985) — The open join's last write failed: keep saying so in the status
    - Method `_mark_saved` (Line 2999) — The open join is written (or was left): clear the failure state.
    - Method `_update_fragments_label` (Line 3004) — Update the fragments read-only label in the details panel.
    - Method `keyPressEvent` (Line 3019) — Keyboard shortcuts for puzzle canvas.
    - Method `confirm_quit` (Line 3087) — Asked by GenizahGUI.closeEvent before the app quits: write a
    - Method `closeEvent` (Line 3102) — Write a pending autosave, wait for active loader threads, close.

## desktop/vs_cache.py

- **Class** `DesktopVSCache` (Line 11) — Local SQLite cache for visual similarity suggestions fetched from server.
    - Method `__init__` (Line 15)
    - Method `get_server_version` (Line 38)
    - Method `set_server_version` (Line 42)
    - Method `check_and_update_version` (Line 50) — Check server version and invalidate cache if stale. Called on app startup.
    - Method `get_cached` (Line 63)
    - Method `store` (Line 74)
    - Method `has_cached` (Line 90)
    - Method `get_cached_partners` (Line 93)
- **Class** `VSFetchThread` (Line 107) — Fetch visual similarity suggestions from server for a single manuscript.
    - Method `__init__` (Line 112)
    - Method `run` (Line 117)
- **Class** `VSDownloadThread` (Line 128) — Download full visual_similarity.db with checksum, disk-space, and corruption checks.
    - Method `__init__` (Line 134)
    - Method `run` (Line 139)

## web/pages/search_state.py

- **Class** `SearchUIState` (Line 27)
    - Method `__init__` (Line 28)
- **Class** `AdvancedViewState` (Line 129) — State holder for the Advanced View dialog to enable in-place updates.
    - Method `__init__` (Line 131)
- **Class** `SearchPageRefs` (Line 175) — UI element references and callbacks needed by extracted search_results functions.
- **Function** `restore_search_snapshot` (Line 241) — Hydrate page-scoped state from app.storage.user snapshot.
- **Function** `persist_search_snapshot` (Line 293) — Serialize restorable fields of SearchUIState to app.storage.user.
- **Function** `clear_search_snapshot` (Line 333) — Wipe all search snapshot keys from app.storage.user.
- **Function** `clear_search_filters` (Line 397) — Reset only pre-search filter storage keys (Advanced 'Clear All' filters).
- **Function** `get_search_history` (Line 430) — Get search history from storage.
- **Function** `add_to_search_history` (Line 435) — Add or update a search history entry. Deduplicates by query+mode.
- **Function** `delete_search_history_entry` (Line 469) — Delete a specific history entry by index.
- **Function** `clear_search_history` (Line 477) — Clear all search history.
- **Function** `domain_display_name` (Line 486) — Get display name for a domain (Hebrew if UI is Hebrew, else English).
- **Function** `preview_shows_final_rows` — True when no post-search filter could hide an early row, so the page may show the worker's preview
- **Function** `engine_mode` — the engine mode a web search runs: the page's Exact is the engine's `literal` (whole words, Exact's fast paths). Also used by `/api/search` (search_mode `exact`, since 2026-10-21; the response still says `exact`) and the Joins Lab's single-line search

## shared/composition_windows.py

Where a composition search's windows go, for both engines, and the notices that say when they differ from the settings.

- **Function** `plan_windows` — window starts and size: a short text is one whole-text window; a window always ends on the last word
- **Function** `distinct_windows` — how many different chunk texts the plan searches (what a result's chunk count can reach)
- **Function** `cap_min_chunk_matches` — lowers an unreachable "Min. chunk matches", with a notice
- **Function** `plan_standard` / `standard_notices` — the standard engine's windows, and its notices for a text answered without searching
- **Function** `composition_tokens` — the standard engine's words of a text and their positions: points stripped, a maqaf/paseq/sof pasuq separates two words
- **Function** `chunk_notice_message` — the translated sentence for a notice

## shared/composition_phrase.py

Composition Search, chunk method, with `COMPOSITION_PHRASE_CANDIDATES_ENABLED` on: a chunk's candidates (every page holding all its words in every spelling its verifier accepts), ranked by the phrase, read within a budget; `max_freq` in distinct pages holding the verified phrase.

- **Function** `applies` — the switch is on and the mode is Exact, Variants or Fuzzy
- **Function** `read_budget` — the documents one chunk may read: at least two for each of max_freq + 1 pages, within the base budget and the cap
- **Class** `Run` — one run's state: candidate clauses (`candidates`), the phrase ranking clause (`rank_clause`, dropped when Tantivy refuses it), `fetch`, and each row's chunk kinds
- **Function** `collect_chunk` — read, verify, classify (frequent, open, undetermined) and record one chunk; an undetermined chunk marks the run cut off
- **Function** `overlapping_matches` — every match in a text, a match beginning inside the previous one included (crossings)
- **Function** `finalize` — each row's filter: the filter text; common only when every chunk that matched it is common

## shared/composition_phrase_switch.py

The `COMPOSITION_PHRASE_CANDIDATES_ENABLED` switch without the engine, read on every call: `phrase_candidates_enabled`, `max_freq_counts` (`pages_with_words` / `pages_with_phrase`), for the "?" help and the public API.

## web/variant_preferences.py

Variant and Lab preferences of one website visitor, kept in that visitor's storage and sent with that visitor's searches; the web never writes the shared LabSettings or its file.

- **Constant** `WEBSITE_DEFAULTS` — what a visitor who changed nothing gets, and what every API job uses (Basic 30 pairs, ×1, short words one change, the eleven custom pairs, Lab min score 70)
- **Constant** `REQUEST_SETTINGS` — the settings one search may choose, each with its check
- **Function** `request_settings` — checked copies; an unknown name raises
- **Function** `get` / `set` — this visitor's Settings-page value
- **Function** `level_of` — 'basic', 'extended' or 'maximum' for a variant mode or pair count
- **Function** `default_search` — (engine mode, settings) of a search by a visitor who chose nothing, per page (search page: Basic ×1, Extended and Maximum as their own modes at ×2; parallels page: every level as `variants` at Basic's ×1; fuzzy ×2); what every API search runs -- the API offers Basic and Extended for search, Basic for chunk (2026-10-11)
- **Function** `max_changes_table` / `max_changes` / `set_max_changes` — this visitor's ×1-×3 per level (key `search_max_changes_by_level`; the old single `search_max_changes` seeds Extended and Maximum)
- **Function** `for_search` — the complete settings one of this visitor's searches runs with: the level's ×1-×3 in variant modes, ×2 in Fuzzy, Basic's elsewhere

## web/pages/search_results.py

- **Function** `_apply_highlight_marks` — Quick View text as HTML: escaped, search terms marked on the raw text, newlines as `<br>`
- **Function** `_fgp_text_for_display` — decode the HTML entities FGP sidecar text stores (web-side only)
- **Function** `copy_result_text` — async; copy text to the clipboard through `web.clipboard.copy_text_to_clipboard`
- **Function** `show_add_to_list_dialog` (Line 61)
- **Function** `toggle_expansion` (Line 86) — Toggle inline accordion expansion for a result card.
- **Function** `page_browse_url` — `/browse` at the page a result matched (fl_id, volume, page from `raw_header`/`uid`) with its `*marked*` words as `highlight`; the Search cards (`result_browse_url`) and the Parallels cards (`parallels.py::_match_url`) both use it (2026-12-07)
- **Function** `render_results` (Line 115)
- **Function** `render_preview_results` — the rows found so far, shown under "Still searching" while a search runs (no export/filter/pagination; the result re-renders)
- **Function** `create_result_card` (Line 345)
- **Function** `_quick_view_has_reading_view` — whether Quick View builds its version chooser, Edit, Comment and Joins: Browse's `page_has_reading_view`, so also on a page without an automatic transcription (2026-10-29)
- **Function** `open_advanced_dialog` (Line 752) — Open an enhanced Advanced View dialog with in-place navigation and IIIF image viewer.

## web/pages/browse_state.py

- **Class** `BrowseState` (Line 23) — Holds the state for the browse page.
    - Method `__init__` (Line 26)
- **Function** `page_has_reading_view` — whether the reading view offers its versions, Edit, Comment, Notes and Joins: also on a page without an automatic transcription, not on a synthetic catalogue-only record (2026-10-27)
- **Function** `restore_browse_snapshot` (Line 95) — Hydrate browse snapshot fields; return raw (position, reading_desk) dicts.
- **Function** `persist_browse_snapshot` (Line 154) — Serialize browse position and reading desk state to app.storage.user.
- **Function** `clear_browse_snapshot` (Line 196) — Wipe browse snapshot keys.

## web/pages/browse_desk_document.py

The Reading Desk's document mode on the web (2026-11-18): a PGP document's text shown once for the whole document, not per fragment. Its rules are `shared/reading_desk_document.py` (2026-11-24, shared with the desktop); this module re-exports them and reads the reader's choices from `state.reading_desk_selected_sources`. Tests: `tests/test_reading_desk_document.py`, `tests/render_smoke/test_reading_desk_document_render_smoke.py`.

- **Function** `document_view` / `chosen_source` / `source_label` — the shared rules, with the reader's choices read from the `__document_*__` keys and the web's `tr`
- **Function** `render_document_text_panel` — the view toggle, one selector, the attribution and the whole text; choices live in `state.reading_desk_selected_sources` under the `__document_*__` keys

## web/pages/browse_desk_images.py

The Reading Desk's image side (2026-11-18): one image at a time beside a filmstrip, or all images in one stack. Tests: `tests/render_smoke/test_reading_desk_document_render_smoke.py`.

- **Function** `desk_images` — every page image of every fragment on the desk, in desk order (url, Oxford fallback, viewer id, label)
- **Function** `image_view` — the reader's view, else one at a time beside a document's edition and all images on any other desk
- **Function** `shown_image` — the image on show in the one-at-a-time view (the reader's, else the fragment they came from, else the first)
- **Function** `page_label` — Recto/Verso for a fragment of one leaf, a number beyond that
- **Function** `render_image_pane` — the view switcher (One at a time / All images / Puzzle images), then the filmstrip view, the stack or the puzzle images; one compact toolbar per image, the adjustments behind one button
- **Function** `move_entry` — the desk's fragments with one moved a place up or down (None at either end or when it is not there); `browse.py::move_on_desk` applies it, saves the desk and redraws
- **Function** `move_buttons` — up / down beside a fragment's name, on both image views and the text side's fragment headers (2026-11-21); none on a desk of one, the way out disabled at either end

## web/pages/browse_desk_links.py

The Reading Desk's links beside each image (2026-11-21): the single page's "External link" row, found for one desk fragment when its menu is first opened, off the event loop, kept per sys_id for the process only when every source answered.

- **Function** `fragment_links` — BLOCKING; `{'fragment': [...], 'pages': {page_index: [...]}}`: the image's own Bodleian leaf (`web/services.py::bodleian_links_for_page`, as Browse and Quick View), then NLI Ktiv, the Bodleian part and whole volume, Cambridge CUDL (the record's Cambridge decision), the Katz Center components and viewer (bundled, no sidecar needed), the library's viewer (`NliCrossrefService.get_library_viewer_url`) and the PGP document (each side's, where recto and verso are in two: `get_document_for_fragment(sys_id, page_num)`); with no pages known, the two sides of one leaf; the Bodleian leaf read from the catalogue's shelfmark, not PGP's; each source may fail alone (`complete` False); each address once
- **Function** `image_links` — one image's links: its leaf's, then the fragment's
- **Function** `links_button` — the `open_in_new` menu beside an image (`browse_desk_images.py::_links`), filled on first opening in the visitor's language

## web/static/reading_desk_place.js

The Reading Desk keeps the reader's place when it is redrawn (2026-11-22): a click on a control that redraws the desk (class `rd-redraws`) lets go of the focus, which the browser would otherwise follow to the top of the page as the control is destroyed; `rdSyncPanes(fragCount)` makes the image and text panes of "All images" follow each other by their own scroll (never the page's, not on the observers' first report). Loaded by `web/pages/browse.py` (`VIEWER_STYLES`); checked by `tests/js/reading_desk_place_check.js`.

## web/pages/browse_desk_puzzle.py

The Reading Desk's third image view, "Puzzle images" (2026-11-18; several at once and renamed from "Assembled" 2026-11-21): the pictures of the saved puzzles of the fragments on the desk (a join's recto and verso, or one per page). Read-only; arranging stays in the Fragment Puzzle.

- **Function** `find_joins` — BLOCKING; the visitor's own saved joins (through `web/saved_joins.py`) and the published joins holding at least two of the desk's fragments, best first; either half may fail alone
- **Function** `own_picture_js` — the browser asks `POST /api/puzzle_export` for the picture of the visitor's own join and keeps it for the page's life
- **Function** `shown_joins` — the puzzles on show: the reader's choice (`KEY_JOIN_SHOWN`, ids one per line; `NONE_SHOWN` when cleared), in the order found, else the first `SHOWN_FIRST` (4)
- **Function** `render_join_view` — the lookup off the event loop, then the puzzles shown one under another, each with its own viewer (`rd-viewer-join-<n>`), image toolbar and "Open in Puzzle"; a multiple chooser when there are several, "New Puzzle" to arrange another, or "Arrange in Puzzle" when there is none

## shared/reading_desk_document.py

The Reading Desk's document mode, the rules for both apps (2026-11-24, GS-307; moved from `web/pages/browse_desk_document.py`): while every fragment on the desk belongs to the PGP document it was opened for, the text side is that document's own edition or translation, once, never another document's. Tests: `tests/test_reading_desk_document.py`, `tests/test_desktop_reading_desk_qt.py`.

- **Function** `document_desk` — for the document a desk was opened for and the fragments now on it: whether the sidecar knows the document, whether every fragment on the desk is one of its own (`whole`), and the document's own editions and translations (never another document's)
- **Function** `document_view` — the text view: edition, translation, one text per fragment, or None when the per-fragment desk stays (no document, an outside fragment, no text)
- **Function** `views_on_offer` / `view_sources` / `chosen_source` — the views with a text, then By fragment; the sources a view chooses among; the reader's if still one of the document's, else the first
- **Function** `is_other_desk` / `has_document_text` — a desk opened for a document now holding a fragment from outside it; the document's text is on offer
- **Function** `text_direction` / `source_label` / `source_labels` — a text's direction; its attribution (a translation led by its language), numbered where two read alike

## shared/reading_desk_views.py

The Reading Desk's three image views, the rules for both apps (2026-11-22, GS-294; the web desk keeps its own copies in `web/pages/browse_desk_images.py` until its puzzle-images change lands). Tests: `tests/test_reading_desk_views.py`.

- **Function** `image_view` — the reader's view, else one at a time on a document's desk and all images on any other; the puzzle images only while offered
- **Function** `join_is_offered` — the puzzle images are offered on a desk of two or more fragments
- **Function** `is_document_desk` — the desk was opened for a PGP document, every fragment on it is the document's, and the document has an edition or translation with text (the web's document-mode rule)
- **Function** `page_label` — Recto/Verso for a fragment of one leaf, a number beyond that (with the caller's `tr`)
- **Function** `image_key` / `shown_image` — an image's key; the image on show in one at a time (the reader's, else the fragment they came from, else the first)
- **Function** `image_fl_id` / `text_page_for_image` — the NLI FL id of an image; the text page shown with it, found by that id only, never by position (None: the fragment's whole text)
- **Function** `move_entry` — the desk's fragments with one moved up or down (None at either end); dicts or objects with `sys_id`

## shared/reading_desk_puzzles.py

The Reading Desk's puzzle images, the rules for both apps (2026-11-22, GS-294): which saved puzzles hold the desk's fragments, best first, and which are on show. Tests: `tests/test_reading_desk_puzzles_shared.py`.

- **Function** `own_joins` / `published_joins` / `rank_joins` / `find_joins` — BLOCKING; the reader's own saved puzzles (any object with `list_documents_for_fragment` and `load_document`) and the published ones holding at least two of the desk's fragments, ranked most fragments first, own before published, newest first
- **Function** `shown_joins` / `choice_of` — the puzzles on show (the reader's choice, ids one per line, else the first `SHOWN_FIRST` (4); `NONE_SHOWN` a cleared list; a lone puzzle always); the stored choice for the ones ticked
- **Function** `join_label` — the puzzle's name and whose it is
- **Function** `join_fragments` — an own puzzle's fragments as `PuzzleFragment`s for the composer (an unreadable row is logged, not dropped in silence)

## desktop/reading_desk_images.py

The desktop Reading Desk's image side (2026-11-22, GS-294): the view switcher, one image at a time beside a strip of thumbnails, all images. The host (`genizah_app.py`, `_browse_rd_*`) hands it the desk's state and image lists. Tests: `tests/test_desktop_reading_desk_qt.py`.

- **Function** `fragment_image_list` — a fragment's images from its metadata cache entry (the library's own when they number as NLI's, else NLI's; else its FL id)
- **Function** `desk_images` / `desk_view` / `desk_shown_image` — every image of every fragment (key, label, address, FL id); the view; the image on show, one rule for both sides
- **Function** `bounded_image` — an image kept no larger than `IMAGE_MAX_SIDE` on its long side
- **Class** `ImageAdjustButton` — brightness, contrast, gamma and invert behind one button, for one viewer
- **Function** `image_controls` / `reset_view` — one row: zoom, rotate, the adjustments, reset view; the first label (the name) gives way in a narrow pane
- **Function** `move_buttons` — ▲ ▼ for a fragment, none on a desk of one, disabled at the ends
- **Class** `ReadingDeskImagePane` — one frame for the three views (`head_cell` controls over `main_cell` the image(s); the switcher over `side_cell`, the thumbnails or the puzzle list); signals `image_chosen`, `view_changed`, `navigate_requested`, `remove_requested`, `move_requested`, `arrange_requested`, `open_puzzle_requested`; `set_desk` redraws, `stack_scroll_bar` (all images only) for the text side's scroll sync, `shutdown` retires every loader; thumbnails load three at a time; the puzzles found are kept until the view is chosen again

The host's side (`genizah_app.py`): `_browse_rd_place_image_pane` (stretch and half the room; the sizes before the desk kept), `_browse_rd_document_desk` (the desk's PGP document, asked once per set of fragments), `_browse_rd_render_text` (`desktop/reading_desk_text.py`), `_browse_rd_document_link`, `_browse_rd_entry_text` / `_browse_rd_source_options` / `_browse_rd_choose_text` (a fragment's chosen text, `ReadingDeskEntry.chosen`), `_browse_rd_sync_version_combo` / `_browse_rd_restore_version_combo` (the "Version" chooser on the desk), `_browse_rd_move_entry`.

## desktop/reading_desk_text.py

The desktop Reading Desk's text side (2026-11-24, GS-307; moved out of `genizah_app.py`): on a PGP document's desk, the document's own edition or translation once, with Edition / Translation / By fragment above it; else every fragment's text, or with one image on show its fragment alone. The host (`genizah_app.py`, `_browse_rd_*`) keeps the state. Tests: `tests/test_desktop_reading_desk_qt.py`.

- **Function** `desk_text_html` — the text pane's HTML and each text's lines for the gutter
- **Function** `source_key` / `source_options` / `entry_text` / `version_data` — a fragment's texts: the key of each, the chooser's items, the one shown (on a document's desk in By fragment, its own FGP or automatic transcription first), an item in the browse chooser's vocabulary for the Cite bar
- **Function** `fragment_scope` — the desk's PGP document while its text is By fragment: each fragment then offers that document's PGP sources and its own, never another document's, even a choice kept from before
- **Function** `desk_view` / `shown_source` / `document_options` — the document text's view, the edition on show, the Version chooser's items in a document view
- **Function** `choose_view` / `choose_source` / `ask_source` / `follow_link` — the reader's choices (`ReadingDeskState.text_view`, `edition`, `translation`, kept in the session file), [Change version], the text's `genizah://rd-doc-*` links

## desktop/reading_desk_puzzles.py

The desktop Reading Desk's puzzle images (2026-11-22, GS-294): several puzzles one under another, a "Puzzles shown" chooser, "New Puzzle" and "Open in Puzzle". Tests: `tests/test_desktop_reading_desk_qt.py`.

- **Function** `own_snapshot` — the reader's own saved puzzles read on the UI thread (joins.db connections are bound to their thread)
- **Function** `public_client` — a Supabase client of the worker's own, public reads only
- **Class** `PuzzleLookupThread` — the published puzzles, ranked with the own snapshot
- **Class** `PuzzlePictureThread` — an own puzzle's picture composed by `shared/puzzle_export.py`, with the number of fragments left out for want of an image
- **Class** `PublishedPuzzleThread` — a published puzzle's record, fetched before the host copies it into the reader's own puzzles ("Open in Puzzle")
- **Class** `PuzzleImagesView` — the image column; `head` ("New Puzzle") and `side` (every puzzle found, its picture and a check box) for the pane's other cells; `begin()` looks for the puzzles once the host has connected `found`; one picture prepared at a time, each kept for the session (`_PICTURES`, six)

## web/pages/browse_enrichment.py

- **Class** `BrowsePageRefs` (Line 33) — UI element references and callbacks needed by extracted browse_enrichment functions.
- **Function** `load_enrichment` (Line 66) — Phase B: Load PGP + FJMS enrichment data in background.
- **Function** `update_enrichment_sections` (Line 404) — Update enrichment placeholder containers after Phase B completes.
- **Function** `populate_bib_catalog_buttons` (Line 464) — Populate bibliography and catalog buttons in the page navigation pane.

## web/home_query.py

- **Function** `home_query_target` (Line 44) — The URL a go-to box navigates to for ``text``, or None if blank. One routing for the homepage hero box, the header box and the /search box's system-number case: `search_box_input_kind` decides -- sys_id -> `/browse?sys_id=`, shelfmark -> `/browse?shelfmark=`, anything else (English words, Hebrew typed on the English layout) -> `/search?q=` (2026-11-04; before, all Latin text went to Browse as a shelfmark). Optional `has_shelfmark` predicate: Latin text with a digit the rules call text is looked up in the catalogue first (`Mingana 9`). A search-mode sign and a space come first (`mode_sign_target`, 2026-11-18); keyword `catalog_served` (the pages pass `catalog_available()`) makes `%` one. Tests: `tests/test_home_query_routing.py`.
- **Function** `mode_sign_target` — `/search?q=<query>&mode=<mode>` for a sign and a space (`$ שלום` -> Title, the sign removed; the sign alone opens /search in its mode), else None; `shared/search_mode_signs.py::split_mode_sign`. `R` (the one letter sign) gives way to text of an `R` shelfmark's shape (`R_SHELFMARK_RE`: `R 15` Mosseri, `R II 5` Turin), decided from the text, never the catalogue lookup (False until its index is built); any other text after `R` is an Advanced (formerly Responsa) query, digits only too. Wiring: `tests/render_smoke/test_go_to_box_mode_signs_render_smoke.py`.
- **Function** `catalogue_has_shelfmark` — the pages' `has_shelfmark`: `state.meta_mgr.has_shelfmark`, False when the catalogue is not loaded or the lookup fails; the pages call `home_query_target` with it via `run.io_bound`.

## shared/search_box_input.py

What a search or go-to box holds (moved from `web/` on 2026-11-04, so the desktop's Go to box shares the website's rule; desktop must not import `web/`). Tests: `tests/test_search_box_input.py`, `tests/test_quick_open.py`.

- **Function** `has_hebrew_or_arabic_letter` — True when the text holds a Hebrew or Arabic LETTER (niqqud, cantillation and Arabic-Indic digits do not count). Here since 2026-11-04; `shared/quick_open.py` and `web/home_query.py` re-export it.
- **Function** `search_box_input_kind` — ``'sys_id'``, ``'shelfmark'`` or ``'text'`` for what the search box holds.
- **Function** `typed_as_shelfmark` — True when the search box holds a shelfmark (not a system number, not words).
- **Function** `go_to_kind` — where a go-to box sends the text: ``'sys_id'`` / ``'shelfmark'`` / ``'text'`` (None if blank); `search_box_input_kind`, plus the optional catalogue check `has_shelfmark` for text with a digit and no Hebrew/Arabic letter (`Mingana 9`). One rule for `web/home_query.py::home_query_target` and `shared/quick_open.py::quick_open_target`.
- **Function** `split_placeholder` — ``(before, after)`` the placeholder in a translated sentence, so the query can be rendered as a link between the two halves.

## shared/empty_search_offers.py

What a text search that found nothing offers next, and in which order (2026-12-09, v12.0.0; pure, no Qt or NiceGUI, so the desktop can use it later). The order follows an analysis of searches that found nothing. Tests: `tests/test_search_empty_state.py`.

- **Function** `offer_order` — after an Exact / Variants / Fuzzy search with a query: a query with a Latin, Greek or Arabic letter gets Catalog, Fuzzy, Variants; a Hebrew one Fuzzy, Variants, Advanced (`'responsa'`, only for Hebrew words: `offers_advanced`, run as `advanced_query`, `#` before the first word), Catalog; `'parallels'` (the link to Parallels Search) first for `PASSAGE_FIRST_WORDS` (8) words or more, else after Fuzzy's place. Leaves out the mode just run, the catalogue unless offered, and Parallels unless offered and the query holds `PASSAGE_MIN_LETTERS` (40, the ordinary span: `/parallels` takes no length parameter).
- **Function** `query_script` — `'other'` for a Latin, Greek or Arabic letter, else `'hebrew'` (also the analytics' `script`).
- **Function** `passage_letters` — the letters Parallels Search reads (`shared/passage_normalize.py::norm_stream_fast`).
- **Function** `word_count` — the words, split at whitespace.
- **Function** `rerun_box_text` — the box text that runs a query again in a target mode: the target's sign and a space first when the box would read a sign at its start; in Advanced the query as it is (moved from `web/pages/search_input_notice.py`, which re-exports it, so the desktop shares it).

## shared/search_mode_signs.py

The search-mode signs, one table for every box (2026-11-18): the engine's `parse_query_syntax`, the /search box's live switch (`web/pages/search.py`, `on_query_input_change`) and the go-to boxes (`web/home_query.py::mode_sign_target`); also the desktop query box's shortcuts tooltip (`desktop/catalog_search.py::signs_tooltip`, one line a sign named by `SIGN_NAMES`, `%` only where the catalogue is offered). Tests: `tests/test_search_mode_signs.py`, `tests/test_desktop_mode_signs_tooltip.py`.

- **Constant** `MODE_SIGNS` — (sign, mode): `???` `??` `?` `=` `~` `/` `$` `#` `%` `&` `R`, a sign that begins another after it; of a mode's two, the one offered first (`&` before `R`, both Advanced, formerly Responsa).
- **Constant** `LEGACY_SIGNS` — `R` and `/`: still read, never offered (the desktop shortcuts tooltip leaves them out; Help names `&`). `/` chooses Regex, now the Advanced mode's Regex switch.
- **Constant** `CATALOG_MODE` — `'Catalog'`, the mode of `%`, a sign only where the catalogue text search is served.
- **Function** `split_mode_sign` — ``(mode, query)`` when the text begins with a sign and a space (``'$ שלום'`` -> ``('Title', 'שלום')``), else ``(None, text)``; keyword `catalog_served` for `%`.

## shared/query_clean.py

Invisible characters removed from a typed or pasted search query (2026-12-05). Such a query matched nothing (the verifier's pattern was built from the term as given) and a mark before a mode sign hid the sign. A named set, not all of category Cf (every other format character is left alone): bidi marks, embeddings, overrides and isolates, the word joiner, the BOM and the soft hyphen are removed; a zero-width space is a word boundary (a space between words, removed at an edge); ZWNJ / ZWJ are kept only between two Arabic-script letters. A Regex pattern is never cleaned. No NFC: the index's text is not NFC-normalized. Called by `SearchEngine.execute_search` / `execute_search_leg` (every mode but Regex) / `parse_query_syntax` (to find the sign) / `metadata_search_ids` / `words_occur`, `shared/search_mode_signs.py::split_mode_sign`, and where the search boxes read a query (`web/pages/search.py`, `genizah_app.py`, `web/search_api.py`) in place of `str.strip()`. Tests: `tests/test_query_clean.py`.

- **Function** `strip_format_chars` — a query (not a Regex pattern) with the invisible characters handled as above; anything else returned as given.
- **Function** `strip_leading_invisible` — only the whitespace and invisible characters at the start removed: where a sign is looked for, and what follows a Regex sign.
- **Function** `clean_query` — the drop-in replacement for `.strip()` where a box's query is read (its mode not yet known): the start cleaned, whitespace at the end; marks alone are an empty query. With `regex=True` (the box is in Regex mode already: chosen, or by the live `/ ` shortcut) plain `.strip()`, and the apps then read no sign in it (`parse_query_syntax`'s bypass on the web, the pattern as typed on the desktop).
- **Function** `clean_words` — a list of NOT-words, each cleaned (a zero-width space inside splits it), the emptied ones dropped.

## web/public_name.py

- **Function** `clean_public_name` (Line 39) — the name as it will be stored, or None (blank, or contains `@`).
- **Function** `suggested_public_name` (Line 51) — the name the person's own sign-in carries (Google's), to prefill.
- **Function** `needs_public_name` (Line 61) — True while `public_name_confirmed` is false and the full name empty (migrations/profiles_public_aliases.sql).
- **Function** `maybe_ask_public_name` (Line 67) — called by `create_auth_buttons`; opens the dialog once per account, re-reads a profile cached before the column existed.
- **Function** `show_public_name_dialog` (Line 104) — the one-time "How should your name appear?" dialog: "Use my name" (full name, prefilled from the sign-in data) or "Use the alias"; both set the flag.

## web/search_bootstrap.py

- **Function** `matches_saved_run` — True when a stamped URL (`run=` code, query, mode, Responsa options) is the address of a saved run.
- **Function** `resolve_search_bootstrap` — Resolve whether persisted search UI state should be reused for this request (Back by run code; rejoin a running search).
- **Function** `address_variant_level` — the level `??`/`???` from a go-to box names (`/search?mode=variants_extended`), for the slider on that page: a fresh address only (not Back, not a rejoined run), never saved (2026-11-18, PR #52).

## web/search_runs.py

What a search page left, kept on the server for Back: one entry per run, keyed by browser and run code (PR #436).
- **Class** `SearchRun` — the running job (followed by a page reached by Back) or the page's snapshot once it ran.
- **Function** `new_stamp` / `start_run` / `get_run` / `finish_run` / `update_run` — register, find, save and update a run; bounded by age, per browser and in total.

## v8.3.0 Decomposed Modules

Modules created by the v8.3.0 god-file decomposition (Phases 122-127), holding code
moved out of `genizah_core.py` (→ `shared/*`) and `genizah_app.py` (→ `desktop/*`).

## shared/config.py

- **Class** `Config` (Line 15) — Static paths and limits used by the application and by bundled binaries.
    - Method `_pick_writable_dir` (Line 18) — Prefer primary; if we cannot create/write there, use fallback.
    - Method `_get_documents_dir` (Line 38) — Best-effort Documents directory (Windows-aware), falling back to home.
    - Method `data_may_be_opened` — Whether a pickle in the data folder may be opened before the start gate: `DATA_LOCATION_STATE` (`data_location.state()` at import) is `ok` and, with a pointer, `data_location.marker_holds` reads the marker again. `INDEX_DIR` order: `GENIZAH_INDEX_DIR`, the portable `Genizah_Index` (both call `data_location.disable_pointer()`), the pointer, legacy, `%LOCALAPPDATA%`; with the state not `ok` nothing is created, `REPORTS_DIR` names the Documents folder untried, `FILE_V8` is not looked for in the data folder. `_pick_writable_dir`'s fallback never raises.
    - Method `resource_path` (Line 143) — Return absolute path to bundled resources.

## shared/variants.py

- **Constant** `DEFAULT_MAX_CHANGES_BY_PRESET` — ×1 Basic, ×2 Extended and Maximum (owner ruling 2026-09-28)
- **Function** `variant_preset_of` — the level a pair count belongs to (under 70 Basic, under 150 Extended, else Maximum)
- **Function** `max_changes_by_preset` — a checked per-level ×1-×3 table; a legacy single value seeds Extended and Maximum only
- **Method** `VariantManager.variants_overflowed` — whether a word's spellings were cut at the budget (feeds "N+")
- **Class** `VariantManager` (Line 21) — Generate spelling variants for Hebrew search terms using unified frequency-based pairs.
    - Method `make_multimap` (Line 50) — Create bidirectional mapping from character pairs.
    - Method `__init__` (Line 58)
    - Method `_get_custom_pairs` (Line 69) — Parse custom variants from settings.
    - Method `_get_pairs_count` (Line 101) — Get the number of variant pairs to use.
    - Method `_get_unified_pairs` (Line 117) — Get top N pairs from unified variant list, split into single-char and multi-char.
    - Method `_get_multichar_pairs_for_mode` (Line 138) — Get multi-character pairs based on search mode and settings.
    - Method `_generate_multichar_variants` (Line 154) — Generate variants using multi-character substitution pairs.
    - Method `_rebuild_maps` (Line 183) — Build variant maps from unified frequency-sorted pairs list.
    - Method `set_settings` (Line 207) — Update settings reference, rebuild maps, and clear cache.
    - Method `set_variant_level` (Line 213) — Update variant pairs count (slider value) and rebuild slider map.
    - Method `get_variant_level` (Line 229) — Get current variant pairs count.
    - Method `get_max_variant_pairs` (Line 233) — Get total number of available variant pairs.
    - Method `_get_max_changes_for_length` (Line 237) — Dynamic max_changes based on term length to prevent combinatorial explosion.
    - Method `hamming_distance` (Line 261) — Calculate character difference count between term and variant.
    - Method `generate_variants` (Line 267) — Generate variants with early termination and smart position filtering.
    - Method `get_variants` (Line 317) — Generate spelling variants for Hebrew search terms.
    - Method `clear_cache` (Line 415) — Clear the variant cache.

## shared/codicological.py

- **Class** `CodicologicalManager` (Line 20) — Manages codicological units (Parts) for Oxford manuscripts.
    - Method `__init__` (Line 29)
    - Method `load` (Line 46) — Load Oxford database and build all mappings.
    - Method `_build_part_mappings` (Line 78) — Build part_metadata and volume structure from JSON.
    - Method `_build_folio_mappings` (Line 106) — Build folio→part mappings using CSV data.
    - Method `_resolve_part_by_folio_range` (Line 141) — Resolve a shelfmark to its Part using folio_range from JSON.
    - Method `_get_folio_number` (Line 182) — Extract folio number from shelfmark for sorting.
    - Method `_build_autocomplete_list` (Line 189) — Build autocomplete entries for Parts with 'part X' suffix.
    - Method `get_part_for_folio` (Line 222) — Get the Part ID for a given system ID (folio).
    - Method `get_folios_for_part` (Line 226) — Get all system IDs (folios) belonging to a Part, in order.
    - Method `get_part_metadata` (Line 230) — Get full metadata for a Part.
    - Method `get_part_images` (Line 234) — Get all images for a Part.
    - Method `get_part_display_name` (Line 239) — Get display name for a Part (with 'part X' suffix).
    - Method `get_part_label` (Line 251) — Return a short Part label suitable for shelfmark suffixes (e.g., "part 23").
    - Method `is_part_id` (Line 262) — Check if an identifier is a Part ID (vs a regular shelfmark).
    - Method `parse_part_identifier` (Line 274) — Parse an identifier that might be a Part.
    - Method `get_image_for_folio` (Line 316) — Get the specific image URL for a folio within its Part.
    - Method `get_all_images_for_part` (Line 353) — Get all images for a Part with their labels.
    - Method `get_adjacent_part` (Line 357) — Get the next or previous Part in the same volume.

## shared/responsa.py

- **Function** `_tr` (Line 19) — Translate text if current language is Hebrew.
- **Class** `ResponsaComponent` (Line 72) — Structured representation of a single token in a parsed Responsa query.
- **Function** `parse_responsa_query` (Line 91) — Parse a Responsa-Project style query string into a list of ResponsaComponent objects.
- **Function** `_has_line_break_syntax` (Line 144) — Check if a query string contains line-break syntax (| characters).
- **Class** `LineGroup` (Line 177) — A constraint on one line of text in a line-break search.
- **Function** `_parse_line_break_query` (Line 192) — Parse a Responsa query with line-break syntax into line groups.
- **Function** `extract_per_pair_gaps` (Line 322) — Extract per-pair gap values from [N] tokens in a Responsa query.
- **Function** `generate_tabular_syntax` (Line 364) — Generate Responsa syntax string from tabular builder state.
- **Function** `_tokenize_responsa_query` (Line 462) — Split a Responsa query into tokens, respecting parentheses as grouping.
- **Function** `_parse_single_token` (Line 492) — Parse a single Responsa query token into a ResponsaComponent.
- **Function** `expand_grammatical_prefixes` (Line 621) — Expand a Hebrew word with all grammatical prefix combinations.
- **Function** `expand_judeo_arabic` (Line 643) — Expand a Judeo-Arabic word with definite article and preposition forms.
- **Function** `expand_grammatical_suffixes` (Line 702) — Expand a Hebrew word with all grammatical suffix combinations.
- **Function** `expand_plene_defective` (Line 730) — Generate plene/defective spelling variants of a Hebrew word.
- **Function** `_count_expanded_terms` (Line 777) — The number of terms the lookup of *components* holds: every form, and a star
- **Function** `_apply_explosion_guard` (Line 835) — Apply the explosion guard to prevent combinatorial blowup in Responsa queries.
- **Function** `_expand_inline_alternation` (Line 977) — Expand an inline alternation pattern into a regex.


## shared/responsa_match.py

- **Class** `ResponsaQueryRefused` (Line 64) — A query the engine does not search yet: refused with a message, never zero rows.
    - Method `__init__` (Line 73)
- **Function** `_star_word_ok` (Line 77) — One star at the start, one at the end, or one at each end of a word with
- **Function** `refuse_unsupported_stars` (Line 90) — Raise ResponsaQueryRefused when a component holds a star shape Phase 1 cannot
- **Function** `rewrite_both_end_stars` (Line 110) — ``*X*`` -> ``#X#`` in place (today's meaning until Phase 3); True if any was.
- **Function** `_inline_forms` (Line 132) — ``אירו(ס/ש)ין`` -> ``['אירוסין', 'אירושין']``: every choice of every group, in
- **Function** `literal_forms` (Line 153) — The component's own words: an OR group's words, or an inline alternation spelt
- **Class** `_OverLimit` (Line 162) — The expansion passed the guard's limit (raised early, before it is complete).
- **Class** `_Budget` (Line 166)
    - Method `__init__` (Line 167)
    - Method `take` (Line 171)
- **Function** `_variants` (Line 177)
- **Function** `expand_stems` (Line 183) — The component's finite forms: its words, then plene/defective (``%``), the
- **Function** `_star_list` (Line 222) — Today's retrieval list of a star word (Phase 1; Phase 3 replaces it): ``*X``
- **Function** `retrieval_terms` (Line 238) — Every form the lookup asks for: the stems, and a star word's list.
- **Function** `expand_under_guard` (Line 247) — Expand *components* (positive ones; negated words are letters to exclude) under
- **Function** `_class` (Line 318) — A character class of *points* (sorted code points), as ranges.
- **Function** `edge_classes` (Line 333) — (continues, looked past): ``_continues_word``'s characters (letters, decimal
- **Function** `start_edge` (Line 356) — Before a bounded word. Lenient (the check): rejects only a word whose
- **Function** `end_edge` (Line 369) — After a bounded word: Exact's ``_ends_word`` exactly (a lookahead may be any
- **Class** `WordPlan` (Line 381) — One positive component, compiled.
    - Property `star` (Line 388)
    - Property `bounds` (Line 392) — (start bounded, end bounded): a star relaxes only its own side (§4).
    - Property `original_words` (Line 400)
    - Method `terms` (Line 403)
    - Method `tantivy_dict` (Line 406) — The component dict build_tantivy_query / component_query_string read.
    - Method `body` (Line 419) — The word's own pattern, without edges.
- **Function** `plans_from_dicts` (Line 433) — WordPlans from the component dicts build_regex_pattern has always taken
- **Function** `_separator` (Line 456) — The text between two words: non-word characters, with up to *gap_val* words.
- **Class** `CompiledResponsa` (Line 464) — A Responsa query compiled for retrieval, check and highlight.
    - Property `expanded_count` (Line 477)
    - Property `has_star` (Line 481)
    - Method `compile_check` (Line 484)
    - Method `accept` (Line 488) — Exact's whole-word predicate on every word the match holds (§5.2): the
    - Method `retrieval` (Line 502) — The lookup on *index* (its own schema; plan §5.1, Codex 2.4): per word its
- **Function** `_names` (Line 510)
- **Function** `_word_piece` (Line 514)
- **Function** `_sequence` (Line 523) — Words joined by separators. The first word gets no start lookbehind in the
- **Function** `build_patterns` (Line 546) — (check pattern, highlight pattern, groups) for the word sequence *plans*.
- **Function** `compile_components` (Line 597) — Compile parsed *components* (one query, no line groups) into a CompiledResponsa.
- **Function** `_line_word_separator` (Line 636) — Between two words of one line (never crosses a line break): whitespace, with
- **Function** `compile_line_groups` (Line 644) — Compile a line-break query (``_parse_line_break_query``'s groups) through the
- **Function** `build_line_patterns` (Line 697) — (check, highlight, groups) of a line-break query: each group one line pattern,
- **Function** `negated_words` (Line 738) — The letters a ``-word`` excludes: the word, and its plene/defective spellings
- **Function** `component_query_string` (Line 756) — One component's scored clause, as the Responsa query string always had it: the
- **Function** `_rust_escape` (Line 820)
- **Function** `tolerant_patterns` (Line 824) — The tolerant lookup patterns of *forms* (already folded), each one alternation.
- **Function** `tolerant_queries` (Line 829) — ``regex_query``s over *forms*, split until each fits tantivy-fst's size limit.
- **Function** `retrieval_query` (Line 856) — The candidates for *plans* on *index*: per word, its scored clause on *field*,
## shared/joins_manager.py

- **Class** `JoinsManager` (Line 25) — Manages fragment joins with offline-first caching.
    - Method `__init__` (Line 39) — Initialize the joins manager.
    - Method `_get_default_data` (Line 49) — Return the default data structure.
    - Method `_normalize_shelfmark` (Line 60) — Normalize shelfmarks using the canonical module-level function.
    - Method `load` (Line 64) — Load joins from local cache file.
    - Method `save` (Line 83) — Save joins to local cache file.
    - Method `_index_join` (Line 92) — Add a join to the normalized index (by shelfmark and document_id).
    - Method `_unindex_join` (Line 117) — Remove a join from the normalized index.
    - Method `get_joins_for_shelfmark` (Line 137) — Get all joins involving a shelfmark from local cache.
    - Method `get_connected_fragments` (Line 153) — Get all fragments connected to this shelfmark (BFS through joins).
    - Method `get_connected_fragments_by_id` (Line 216) — Get all fragments connected to this document_id (sys_id).
    - Method `has_joins_by_id` (Line 290) — Quick check if a document_id has any joins.
    - Method `has_joins` (Line 296) — Quick check if a shelfmark has any joins.
    - Method `get_join_count` (Line 301) — Get count of joins for a shelfmark.
    - Method `start_background_sync` (Line 308) — Start background sync thread.
    - Method `stop_background_sync` (Line 318) — Stop background sync thread.
    - Method `_sync_loop` (Line 324) — Background sync — runs once at startup only.
    - Method `sync_with_server` (Line 334) — Sync joins with server. Called in background.
    - Method `_fetch_all_joins` (Line 380) — Fetch all joins from server with pagination.
    - Method `_process_pending_operations` (Line 420) — Process any pending create/delete operations.
    - Method `create_join_local` (Line 469) — Create a join locally and queue for server sync.
    - Method `delete_join_local` (Line 511) — Delete a join locally and queue for server sync.
    - Method `get_all_shelfmarks_with_joins` (Line 542) — Get list of all shelfmarks that have joins (for autocomplete).

## shared/joins_lab.py

- **Class** `BuilderRow` (Line 30) — One row in the Joins Lab line-by-line query builder.
- **Class** `SideQuery` (Line 48) — A complete query specification for one side of a join search.
    - Method `__post_init__` (Line 68)
- **Class** `Candidate` (Line 77) — A normalized search result candidate for the Joins Lab.
    - Property `key` (Line 126) — Canonical per-image dedup key: (sys_id, page).
- **Class** `MergeResult` (Line 142) — Result of a text/VS candidate merge operation (Plan 02).
- **Class** `SearchExecutor` (Line 160) — Narrow adapter Protocol over the search engine.
    - Method `execute_search` (Line 172)
    - Method `get_browse_page` (Line 186)
    - Method `get_meta_for_id` (Line 198)
    - Method `get_library_for_id` (Line 201)
- **Function** `_to_int` (Line 208) — Coerce v to int; return None on any conversion failure.
- **Function** `_r_sid` (Line 216) — Extract sys_id from a result dict (sketch L61 accessor).
- **Function** `_r_shelf` (Line 221) — Extract shelfmark from a result dict (sketch L65 accessor).
- **Function** `_r_title` (Line 227) — Extract title from a result dict (sketch L68 accessor).
- **Function** `_r_lib` (Line 232) — Extract library_code from a result dict (sketch L73 accessor).
- **Function** `page_of` (Line 238) — Best-effort 1-based page/image number for a result dict.
- **Function** `normalize_candidate` (Line 258) — Normalize a raw engine result dict to a Candidate.
- **Function** `resolve_other_side_pages` (Line 294) — Return the set of neighbor page numbers that form the 'other side' of a leaf.
- **Function** `cross_side_membership` (Line 317) — Pure AND/OR set logic for cross-side filtering (transplanted from sketch L400-428).
- **Function** `apply_cross_side` (Line 355) — I/O-bound orchestrator for cross-side AND/OR membership (SC#2).
- **Function** `dedup_candidates` (Line 515) — Deduplicate raw result dicts to one Candidate per (sys_id, page).
- **Function** `merge_candidates` (Line 557) — Merge text and VS candidate lists into a stable, provenance-tagged ordering.
- **Function** `detect_self_match` (Line 611) — Report whether the anchor's own sys_id appears in a fetched result list.
- **Function** `badge_and_tooltip` (Line 649) — Return (icon_name | None, tooltip_text) for a candidate badge.
- **Function** `_match_line` (Line 672) — Return the index of the first line whose content matches the pattern.
- **Function** `htmlify` (Line 706) — Escape corpus text to HTML, optionally highlighting pattern matches.
- **Function** `snippet_html` (Line 736) — HTML snippet centered on the first regex match.
- **Function** `snippet_plain` (Line 758) — Plain-text snippet centered on the first regex match, for table cells.
- **Function** `compose` (Line 781) — Compose a SideQuery into the engine's line-break query syntax.
- **Function** `normalize_order` (Line 873) — 'library' or 'domain'; anything else is 'rank' (the order the search gave).
- **Function** `domain_hebrew_names` (Line 881) — {English: Hebrew} for the domains of ``FjmsService.get_domain_hierarchy()``.
- **Function** `domain_path` (Line 896) — A domain's place in the FJMS tree: [[key, English, Hebrew], ...] from the top (canonical parents from `shared.domain_hierarchy.FJMS_PARENT_OF`; "Other" keyed by its parent).
- **Function** `primary_domain` (Line 924) — A fragment's domain as the Visual Similarity window shows it, with its `domain_path`.
- **Function** `domain_path_of` (Line 943) — A candidate's domain path from its enrichment (or a suggestion's fields); its domain alone when it carries none.
- **Function** `normalize_filter_mode` (Line 958) — 'hide' (leave the chosen values out); anything else is 'show_only'.
- **Function** `filter_passes` (Line 963) — Whether a candidate whose library (or domain) is *value* passes that filter.
- **Function** `path_passes` (Line 975) — filter_passes for a domain path: a chosen parent takes in its branch.
- **Function** `domain_label` (Line 984) — The domain as the user reads it (Hebrew in the Hebrew UI, when it has one).
- **Function** `counted_options` (Line 995) — [(value, label, count)] for each distinct value, in label order; `counted=` counts some candidates only.
- **Function** `domain_tree_options` (Line 1015) — The Domain filter as a tree: [(key, label, count, depth)], canonical FJMS order, a parent counting its branch.
- **Function** `facet_rows` (Line 1055) — Library and Domain options for both Joins Labs, each counting the candidates the other filters keep.
- **Function** `order_candidates` (Line 1075) — The candidates in the search's order, or grouped by library or by domain.

## shared/atomic_io.py

- **Function** `_pauses` (Line 30) — RETRY_DELAYS, then 0.5 s steps, adding up to ``budget`` seconds.
- **Function** `is_busy` (Line 41) — True for the error Windows raises while another program holds the file.
- **Function** `_retry_while_busy` (Line 46)
- **Function** `_read_all` (Line 57)
- **Function** `read_bytes` (Line 62) — Return the whole file, retrying for up to ``budget`` seconds while Windows reports it busy.
- **Function** `replace_file` (Line 71) — ``os.replace(src, dst)``, retried while Windows reports either file busy.
- **Function** `_write_in_place` (Line 76)
- **Function** `_discard` (Line 83)
- **Function** `write_bytes_atomic` (Line 90) — Replace the contents of ``path`` with ``data``, all or nothing.

## shared/lists_manager.py

- **Function** `_tr` (Line 31) — Translate text if current language is Hebrew.
- **Function** `_worth_retrying_at_startup` (Line 44) — Any failed read of lists.pkl is retried at startup, except a file that is gone.
- **Function** `_item_records` (Line 58)
- **Function** `_pop_record` (Line 65)
- **Function** `_queue_record` (Line 73) — An explicit removal of a remembered row: the next upload deletes it, by id and list.
- **Function** `_identity` (Line 91)
- **Function** `_queue_cloud_delete` (Line 96) — The entry left list_id for good: its row there, and any row on its way there, are to be deleted.
- **Function** `_forget_item` (Line 114) — The entry is deleted: every row still remembered for it is to be deleted.
- **Function** `_restore_cloud_row` (Line 132) — The entry is back in list_id before its removal (or move) from there was sent: undone.
- **Function** `_mark_pending_move` (Line 180) — The entry moved from from_list to to_list: its row there goes with it, whatever to_list holds.
- **Function** `_mark_unsent` (Line 204) — A list was changed here in what an upload sends for it: its name ('list_name_unsent'), or
- **Function** `_keep_web_removal` (Line 224) — Keep an entry the website removed: forget its tombstone, so the next upload inserts it again.
- **Class** `ListsManager` (Line 232) — Manages personal lists (starred/saved manuscripts) with tags and notes.
    - Method `__init__` (Line 303) — Initialize the lists manager.
    - Method `_get_default_data` (Line 309) — Return the default data structure.
    - Method `_backup_paths` (Line 340)
    - Method `_read_store` (Line 343) — Unpickle one copy of the store and fill in the fields newer builds expect.
    - Method `load` (Line 378) — Load lists from file, falling back to .bak1, .bak2, .bak3 in that order.
    - Method `_rotate_backups` (Line 416) — Make a copy of lists.pkl the new .bak1: .bak2 -> .bak3, .bak1 -> .bak2.
    - Method `_keep_unreadable_locked` (Line 446) — Copy the lists.pkl that load() could not read to lists.pkl.unreadable-<time>.
    - Method `keep_unreadable_copy` (Line 459) — After a load that could not read lists.pkl, copy it aside now.
    - Method `save` (Line 479) — Save lists to file. Returns True when lists.pkl was written.
    - Method `_tell` (Line 516) — Call a save hook, if one is set; what it raises is logged, not passed on.
    - Method `write_snapshot` (Line 525) — Write the in-memory store (or payload, its pickled bytes) to lists.pkl.<label>, atomically.
    - Method `saves_failing` (Line 541) — True while saves do not reach lists.pkl (see save()): the lists live in memory only.
    - Method `clear_all` (Line 545) — Clear all lists and reset to default state. Used after migration.
    - Method `enable_cloud_sync` (Line 552) — Enable cloud sync for the given user (call after login).
    - Method `disable_cloud_sync` (Line 571) — Disable cloud sync (call on logout).
    - Method `sync_from_cloud` (Line 580) — Pull lists from cloud and merge with local data.
    - Method `is_sync_available` (Line 591) — Check if cloud sync is available (user logged in, network ok).
    - Property `_last_sync` (Line 603) — Get timestamp of last sync (for debouncing).
    - Method `sync_to_cloud` (Line 612) — Push local lists to cloud (keywords as ListsCloudSync.sync_to_cloud: data=, should_stop=, ...).
    - Method `fetch_cloud_state` (Line 623) — The network half of a download (ListsCloudSync.fetch_cloud_state): reads nothing local.
    - Method `apply_cloud_state` (Line 633) — The local half of a download, on this thread (ListsCloudSync.apply_cloud_state).
    - Method `cloud_user` (Line 643) — The account list sync is set up for, or None.
    - Method `remembered_row_ids` (Line 651) — The rows a download confirms, taken from the store on the thread that owns it.
    - Method `begin_upload` (Line 668) — Snapshot lists.pkl.pre-upload and open the journal. Returns (copy, base), two copies of the store.
    - Method `withdrawn_now` (Line 681) — The memberships removed since the upload began: (item id, list id). The engine's withdrawn().
    - Method `_close_journal` (Line 687)
    - Method `finish_upload` (Line 693) — Install an upload's copy, whatever the upload's end (success, failure, stop, error).
    - Method `_began_as` (Line 702) — What the install needs of the store an upload began from.
    - Method `abandon_upload` (Line 706) — The app closes while an upload runs: install what it reported, as finish_upload would.
    - Method `_install_upload` (Line 740)
    - Method `_replay` (Line 754) — The bookkeeping of every edit made during the upload, again, in order, on its copy.
    - Method `_keep_user_deletes` (Line 759) — The deletes queued during the upload that its copy lacks: kept, unless the upload gave that
    - Method `_install` (Line 774) — The copy's cloud identity into the live store; nothing else is touched. Returns whether it changed.
    - Method `_book` (Line 825) — Apply a bookkeeping helper to the live store, and journal it while an upload runs on a copy.
    - Method `_back_in_list` (Line 832) — An entry went into a list: if it left that list since the last upload, it gets its rows back.
    - Method `pending_web_removals` (Line 838) — [(item id, list id)] of entries the website removed that are still in that list here.
    - Method `resolve_web_removals` (Line 849) — Apply the prompt's answers {(item id, list id): 'remove' | 'keep'}. Returns (removed, kept).
    - Method `differing_notes_count` (Line 875) — Entries in a list whose note or tags differ from the account's copy and were left as they are.
    - Method `get_cloud_lists_preview` (Line 888) — Get preview of cloud lists without syncing (for dialog display); should_stop= as the engine's.
    - Method `get_local_lists_summary` (Line 899) — Get summary of local lists for dialog display.
    - Method `get_all_lists` (Line 915) — Get all lists sorted alphabetically (system lists have special handling).
    - Method `get_deleted_lists` (Line 944) — Get soft-deleted lists (trash view).
    - Method `_get_list_item_count` (Line 958) — Get the number of items in a list.
    - Method `create_list` (Line 969) — Create a new list. Returns the list ID.
    - Method `update_list` (Line 996) — Update list properties.
    - Method `update_list_project` (Line 1022) — Assign a list to a project (or clear project).
    - Method `create_project` (Line 1040) — Create a new project. Returns the project ID.
    - Method `get_projects` (Line 1068) — Get projects sorted by name.
    - Method `update_project` (Line 1082) — Update a project's properties.
    - Method `delete_project` (Line 1092) — Delete a project and optionally its lists.
    - Method `_get_next_project_color` (Line 1116)
    - Method `apply_list_layout` (Line 1128) — Apply list ordering and project assignments in one save.
    - Method `delete_list` (Line 1157) — Soft-delete a list (move to trash).
    - Method `restore_list` (Line 1196) — Restore a soft-deleted list from trash.
    - Method `permanently_delete_list` (Line 1210) — Permanently delete a list (no recovery).
    - Method `empty_trash` (Line 1214) — Permanently delete all soft-deleted lists.
    - Method `duplicate_list` (Line 1223) — Duplicate a list with all its items.
    - Method `merge_lists` (Line 1245) — Merge source list into target list.
    - Method `find_duplicate_lists` (Line 1268) — Find all duplicate lists (same name) and return info for resolution.
    - Method `merge_duplicate_group` (Line 1321) — Merge a group of duplicate lists into one.
    - Method `auto_merge_duplicate_group` (Line 1378) — Automatically merge a duplicate group using heuristics.
    - Method `restore_project_hierarchy` (Line 1400) — Restore project hierarchy for orphaned lists by color matching.
    - Method `_build_item_id` (Line 1430)
    - Method `add_item` (Line 1437) — Add an item to a list. Returns True if added, False if already exists.
    - Method `add_items_bulk` (Line 1482) — Add multiple items to a list at once.
    - Method `update_item` (Line 1539) — Update an item's properties.
    - Method `remove_item_from_list` (Line 1567) — Remove an item from a specific list.
    - Method `move_items_to_list` (Line 1587) — Move items from one list to another (their cloud rows follow at the next upload).
    - Method `get_items_in_list` (Line 1604) — Get all items in a list with their metadata.
    - Method `get_item` (Line 1629) — Get a single item's data.
    - Method `is_item_in_any_list` (Line 1639) — Check if an item is in any list (excluding recent).
    - Method `get_item_lists` (Line 1643) — Get list of lists an item belongs to.
    - Method `add_to_recent` (Line 1651) — Add an item to the recently viewed list.
    - Method `get_all_tags` (Line 1695) — Get all tags for autocomplete.
    - Method `add_tag_to_items` (Line 1699) — Add a tag to multiple items.
    - Method `export_list` (Line 1719) — Export a list to a dictionary suitable for JSON serialization.
    - Method `import_list` (Line 1757) — Import a list from exported data. Returns (list_id, imported_count, unidentified_count).
    - Method `shelfmark_sort_key` (Line 1805) — Sort key for shelfmarks that handles dots correctly.
    - Method `get_items_sorted` (Line 1823) — Get items in a list, sorted by the specified field.
    - Method `get_item_copy_text` (Line 1848) — Generate text for copying item info.

## shared/lists_sync.py

- **Function** `_held_state` (Line 84) — The parts of a list's own state its LIST_STATE_UNSENT mark holds back (a set of LIST_STATE_FIELDS).
- **Function** `_norm` (Line 104)
- **Function** `_id_key` (Line 111)
- **Function** `_after` (Line 115) — One page of a keyset read (ListsCloudSync._paged): the rows after row id `after`.
- **Function** `_item_identity` (Line 125) — (sys_id, fl_id, page) of a local item: its fields, else the ::fl:: / ::img:: parts of its key.
- **Function** `_row_identity` (Line 138)
- **Function** `_same_entry` (Line 144) — True only when two identities are certainly one entry.
- **Function** `_clean` (Line 170)
- **Function** `_has_lines` (Line 174) — small is empty, equal to big, or a run of complete lines of big (never a raw substring).
- **Function** `_separators` (Line 181) — The line kept notes are joined with, in English and in Hebrew (a note may hold either).
- **Function** `_blocks` (Line 192) — The texts a kept note is made of: the parts between its marker lines.
- **Function** `_holds` (Line 200) — big already contains small: as complete lines, or every text small was kept from.
- **Function** `_same_text` (Line 209) — Equal, or each holds the other: the same notes kept in another order.
- **Function** `_keep_both` (Line 214) — Both texts: the desktop's, a marker line, then what the cloud's text adds to it.
- **Function** `_fold_notes` (Line 231)
- **Function** `_union` (Line 238)
- **Function** `_tagset` (Line 246)
- **Function** `_tags_filter_literal` (Line 250) — list_items.tags is jsonb: the cs/cd filters take JSON text, never the text[] literal {a,b}.
- **Function** `count_differing_notes` (Line 255) — Entries whose note or tags differ from the account's copy and were left as they are.
- **Function** `remembered_ids` (Line 284) — The rows a download confirms: every non-gone record's, while the store is this account's.
- **Function** `_records` (Line 299)
- **Function** `_is_move_key` (Line 303)
- **Function** `_live_record` (Line 307)
- **Function** `_orphans` (Line 314) — Records for local lists the item is no longer in (a Move, a removal, a merged list).
- **Function** `_orphan_ids` (Line 321)
- **Function** `_base_of` (Line 325) — A copy of the record naming this row (for its note/tag bases), or None.
- **Function** `_drop_record` (Line 333)
- **Function** `_drop_left_tombstones` (Line 341)
- **Function** `rows_index` (Line 349) — Which records name each row: {row id: [(item, list key)]}, for record_row.
- **Function** `record_row` (Line 359) — The only writer of a record. note/tags: the cloud values the local copy is known to include.
- **Function** `_remember` (Line 409) — record_row for a pass, which also tells the pass's on_recorded (an upload on a copy).
- **Function** `_set_field` (Line 420) — The one writer, in an upload, of a list's or project's cloud_id or a list's unsent marks.
- **Function** `apply_account_guard` (Line 441) — Records belong to one account: drop another account's, then claim the store for this one.
- **Function** `_is_missing_column` (Line 461)
- **Function** `_is_url_too_long` (Line 469)
- **Function** `_insert_rolled_back` (Line 473) — True when an insert error proves nothing was written, so retrying rows one by one is safe.
- **Function** `_session_user` (Line 493) — The user id of the client's current session, or None (no session, or no way to tell).
- **Class** `_Stopped` (Line 503) — should_stop() said so before a request. Not an Exception: no handler of a failed request takes it.
- **Class** `_Pass` (Line 507) — Everything one sync pass learns; never kept on the sync object.
    - Method `__init__` (Line 510)
    - Method `check` (Line 533) — Called before every request: raises _Stopped once should_stop() is true.
    - Method `withdrawn_now` (Line 538) — The memberships the user removed while this pass ran (read right before a write is sent).
    - Method `records_naming` (Line 548) — Which records name each row: built at the pass's first record, then kept by record_row.
    - Method `prove_auth` (Line 558)
- **Function** `_list_order` (Line 564)
- **Function** `_syncable_list` (Line 572)
- **Function** `_match_rows` (Line 580) — Pair cloud rows of one list with local items. Returns {row_id: item_id}.
- **Class** `ListsCloudSync` (Line 648) — Handles synchronization between local ListsManager and Supabase.
    - Method `__init__` (Line 673) — Initialize the sync manager.
    - Property `_sync_in_progress` (Line 683)
    - Method `set_client` (Line 686) — Set an external authenticated client (from corrections system).
    - Method `_get_client` (Line 691) — Get Supabase client - preferring the authenticated external client.
    - Method `set_user` (Line 708) — Set the current user ID (UUID from Supabase auth).
    - Method `clear_user` (Line 712) — Clear user ID (on logout), and the client: no request can go out on the signed-out account's.
    - Method `is_sync_available` (Line 717) — Check if cloud sync is available.
    - Method `get_cloud_lists_preview` (Line 732) — Get a preview of cloud lists without syncing.
    - Method `_backup_local_data` (Line 787) — Snapshot the local lists before a sync. Returns True if the snapshot was written.
    - Method `_guard` (Line 813) — Records belong to one account: drop another account's, then claim the store for this one.
    - Method `_paged` (Line 817) — Read every row of a query, a page at a time by row id. Returns (rows, complete).
    - Method `_fetch_list_rows` (Line 860)
    - Method `_read_user_lists` (Line 885)
    - Method `_read_projects` (Line 890) — Every cloud project of the account, in keyset pages as the lists are: (rows, complete).
    - Method `_confirm` (Line 896) — Where are these remembered rows now? Fills pass_.where, pass_.absent and pass_.locate_ok.
    - Method `_may_tombstone` (Line 931) — May this remembered row be taken as removed on the website?
    - Method `_tombstone` (Line 945)
    - Method `_repair_shared_cloud_rows` (Line 957) — Items that hold the same cloud row: fold certain duplicates (download), split the rest.
    - Method `sync_to_cloud` (Line 1012) — Push local lists and items to Supabase.
    - Method `_upload_result` (Line 1059)
    - Method `_upload` (Line 1065)
    - Method `_not_uploaded` (Line 1125)
    - Method `_push_projects_and_lists` (Line 1132) — Projects and lists as before, except that a cloud list has at most one local owner.
    - Method `_push_list_items` (Line 1330) — The item half of an upload, for the given (local list, cloud list) pairs.
    - Method `_tell_progress` (Line 1412) — progress['tell'](done, total), or (done, total, what) for a step that is not a list.
    - Method `_hold_conflicts` (Line 1425) — Entries whose note (or tags) differ on one of their rows and may not be replaced there.
    - Method `_write_list` (Line 1462)
    - Method `_write_unmatched` (Line 1478) — A membership that no row of its list's read paired with.
    - Method `_orphan_choice` (Line 1519) — The orphan whose row this membership takes (moved or adopted): (rank, key, record), or None.
    - Method `_move_orphan` (Line 1553) — Move (or adopt) a row this item left in a list it is no longer in.
    - Method `_orphan_gone` (Line 1614)
    - Method `_reread` (Line 1622)
    - Method `_changes` (Line 1632) — What an upload may change on a paired row.
    - Method `_write_matched` (Line 1686) — A row paired with this membership; only what changed, conditional on what was read.
    - Method `_send_rest` (Line 1715) — After a note/tag change could not be made: send the row's other changed fields alone.
    - Method `_agreed_bases` (Line 1724) — Bases when a note/tag write did not happen: equal values are agreed, the rest unchanged.
    - Method `_patch` (Line 1734) — One PATCH of a row, filtered by id, list and the note/tags it replaces.
    - Method `_insert_rows` (Line 1782) — One batch per list; returned rows are recorded by identity, never by position.
    - Method `_insert_one` (Line 1855)
    - Method `_pending` (Line 1873) — This account's pending removals (another account's wait for it).
    - Method `_suppressed` (Line 1878) — {cloud list id: the rows there this account waits to delete} (a download leaves them out).
    - Method `_has_deletes` (Line 1885)
    - Method `_send_deletes` (Line 1889) — Explicit removals, then the moved rows whose destination has its own row.
    - Method `_unqueue` (Line 1904)
    - Method `_send_explicit` (Line 1908) — One explicit removal: DELETE by id and the list this computer last knew, no other condition.
    - Method `_settle_moved_row` (Line 1945) — A moved row no membership took in Phase 2: gone, redundant, or waiting for its list.
    - Method `_delete_row` (Line 1990) — One DELETE of a row, by id and list, and with cond=(note, tags) only as it was read.
    - Method `sync_from_cloud` (Line 2023) — Pull lists and items from Supabase and merge with local data: the fetch and the
    - Method `_download_result` (Line 2052)
    - Method `_fetch_failed` (Line 2056) — A download whose fetch did not complete: nothing local was read or changed.
    - Method `fetch_cloud_state` (Line 2067) — The network half of a download: reads the cloud, reads and writes nothing local.
    - Method `_fetch` (Line 2084)
    - Method `apply_cloud_state` (Line 2106) — The local half of a download, from fetch_cloud_state's state: snapshot, merge, save.
    - Method `_apply` (Line 2119)
    - Method `_fetch_cloud_state` (Line 2141) — Everything a download needs from the cloud; reads nothing local and writes nothing.
    - Method `_apply_projects` (Line 2162) — Cloud projects mapped to local ones by name, as before.
    - Method `_cloud_deleted_at` (Line 2199)
    - Method `_map_lists` (Line 2216) — Each local list's own cloud list, and the same-name cloud lists read for it.
    - Method `_apply_cloud_state` (Line 2364) — The local half of a download: map lists, fold rows into items, reconcile notes once per item.
    - Method `_walk_list` (Line 2482) — The rows of one local list's own and same-name cloud lists: pair, fold or create.
    - Method `_plan_list` (Line 2533)
    - Method `_new_item` (Line 2636) — An unmatched row that is no local entry's: a new item at a free key.
    - Method `_judge_unseen` (Line 2667) — A remembered row of this membership that no read or confirmation paired with it.
    - Method `_sweep_unowned` (Line 2683) — Memberships whose local list has no cloud list of its own in this pass (deleted there, or none yet).
    - Method `_reconcile` (Line 2706) — Every cloud value that reached this entry in this pass, applied at once, in row-id order.
    - Method `sync_list_to_cloud` (Line 2762) — Push a specific list and its items to cloud.
    - Method `sync_item_to_cloud` (Line 2823) — Push one membership (an item in one list) to cloud, as an upload would.
    - Method `delete_list_from_cloud` (Line 2877) — Delete a list from cloud (cascade deletes items).
    - Method `delete_item_from_cloud` (Line 2901) — Delete the one cloud row remembered for this item in this list; nothing else.
- **Function** `get_lists_sync` (Line 2932) — Get or create the lists sync singleton.

## desktop/lists_sync_runner.py

- **Function** `sync_dialog_allowed` (Line 41) — Whether a list-sync question (the sync choice, the website-removal prompt) may open now.
- **Class** `SyncJob` (Line 50) — One queued or running sync. on_done(outcome) is called once, whatever its end.
    - Method `__init__` (Line 59)
    - Method `past_deadline` (Line 77)
- **Class** `ListsSyncRunner` (Line 81) — The one owner of every list sync of the desktop window (see the module docstring).
    - Method `__init__` (Line 84)
    - Property `busy` (Line 107)
    - Property `unsent` (Line 111) — Changes not known to be in the account: edits made since the last upload's copy,
    - Property `closed` (Line 120)
    - Method `invalidate_auth` (Line 123) — A sign-out or a new sign-in: what runs or waits now is stale (it stops, and is not shown).
    - Method `allow_auto` (Line 127)
    - Method `mark_dirty` (Line 131) — Edits were made that no upload has taken yet (while list sync was off).
    - Method `request_auto` (Line 136) — A list changed: upload it now, or once after what runs or waits.
    - Method `run` (Line 148) — Queue a sync ('preview', 'download', 'upload', 'merge'). Returns its job, or None once closed.
    - Method `begin_logout` (Line 160) — No more automatic uploads; one last upload if one is needed, within budget_s.
    - Method `cancel` (Line 184) — Stop a job: a waiting one completes at once; a running one stops before its next request
    - Method `shutdown` (Line 195) — The window closes: install what the upload already did, complete every job, stop. Never blocks.
    - Method `_new_job` (Line 240)
    - Method `_should_stop` (Line 248)
    - Method `_stale` (Line 251) — Checked on the UI thread before a result is used: an old sign-in, or past the sign-out's deadline.
    - Method `_logout_needs_upload` (Line 260)
    - Method `_start` (Line 264)
    - Method `_start_upload` (Line 294)
    - Method `_spawn` (Line 319)
    - Method `_progress_cb` (Line 333)
    - Method `_poll` (Line 340)
    - Method `_drain` (Line 346)
    - Method `_value` (Line 375)
    - Method `_after` (Line 381)
    - Method `_upload_after_download` (Line 435) — A Download sends nothing: when changes made here are still not in the account,
    - Method `_complete` (Line 441) — The one end of every job: once, whatever the exit.
    - Method `_deliver` (Line 474)
    - Method `_tell_progress` (Line 482)
    - Method `_call` (Line 487)

## desktop/community_refresh.py

- **Function** `discovery_rows` (Line 42) — get_discoveries' rows as they are cached. An anonymous discovery's username is never
- **Function** `my_correction_rows` (Line 53)
- **Function** `all_correction_rows` (Line 59)
- **Function** `comment_rows` (Line 65)
- **Function** `join_rows` (Line 71)
- **Function** `_requests` (Line 82) — (key, request) for every read a refresh of ``panels`` makes. Each request returns the
- **Function** `_no_answer` (Line 104)
- **Function** `fetch_community` (Line 109) — Every request a refresh of ``panels`` makes, on the calling thread (the worker's).
- **Class** `CommunityRefreshWorker` (Line 137) — fetch_community on its own thread. ``done`` carries its result, with the window's
    - Method `__init__` (Line 143)
    - Method `cancel` (Line 150)
    - Method `run` (Line 153)
- **Class** `_List` (Line 170) — One list of the tab: which panel it belongs to, its cache key (and its key in a
- **Function** `_show_discoveries` (Line 182)
- **Function** `_lists` (Line 207)
- **Function** `_say` (Line 211)
- **Function** `_offline_text` (Line 216)
- **Function** `_holds_account` (Line 220) — Whether this computer holds a signed-in account: no request (is_logged_in makes one).
- **Function** `_cache_shown` (Line 225) — {cache key: whether the list shows its cached rows}, kept on the window: a list that
- **Function** `_show_cached` (Line 234) — What a list shows before any answer; True when that is its cached rows.
- **Function** `_show_fetched` (Line 255)
- **Function** `_show_puzzles` (Line 276) — The published puzzles: not cached, so shown only from an answer.
- **Function** `_start_fetch` (Line 292) — A CommunityRefreshWorker for ``panels``. A fetch whose answer has not been shown yet is
- **Function** `_drop_fetch` (Line 310)
- **Function** `_refresh` (Line 319)
- **Function** `refresh_community_panels` (Line 341) — Every panel of the Community tab, and its header. Returns at once: the cache now, the
- **Function** `refresh_discoveries_panel` (Line 355)
- **Function** `refresh_corrections_panel` (Line 359)
- **Function** `refresh_comments_panel` (Line 363)
- **Function** `refresh_joins_panel` (Line 367)
- **Function** `on_community_fetched` (Line 371) — A worker's answer, on the UI thread: each list shows the rows read (and caches them),

## desktop/lists_web_removals_dialog.py

- **Class** `WebRemovalsDialog` (Line 34) — One row per entry, each with its own choice; Decide later by default.
    - Method `__init__` (Line 37)
    - Method `_decide_all` (Line 91)
    - Method `_apply` (Line 96)
    - Method `choices` (Line 102) — The decided rows; nothing when the prompt was closed without Apply.
- **Function** `ask_about_web_removals` (Line 107)

## shared/browse_map_utils.py

- **Function** `normalize_shelfmark` (Line 123) — Normalize shelfmarks for consistent matching across the codebase.
- **Function** `natural_sort_key` (Line 174) — Sort strings containing numbers naturally (e.g. 'Item 2' < 'Item 10').
- **Function** `get_library_display` (Line 180) — Return library name for display.
- **Function** `_get_library_prefix_aliases` (Line 211) — Build sorted list of (lowercase_prefix, ) for library name stripping.
- **Function** `_strip_library_prefix` (Line 243) — Strip a leading library name/code prefix from a shelfmark query.
- **Function** `_load_ie_volume_map` (Line 265) — Load IE volume map from JSON file (cached after first call).
- **Function** `_extract_ie_from_header` (Line 310) — Extract IE identifier from a browse_map entry's full_header.
- **Function** `_repair_missing_ie_pages` (Line 316) — Repair browse_map for multi-IE manuscripts where pages from non-primary IEs
- **Function** `dedupe_browse_map` (Line 448) — Deduplicate browse_map pages and tag each page with its IE.

## shared/catalog_shelfmark.py

Catalogue-form shelfmarks (plan `docs/plans/CATALOGUE_SHELFMARK_FORMS_PLAN.md`): the fallback ("T2") that
reads shelfmarks as the NLI catalogue writes them (`Cambridge University Library, Ms. T-S K 08.026`,
`Mosseri, Jacques, Ms. VIII.402`), run only when the resolver found no exact match.

- **Function** `zs` / `zkey` / `numbers` — leading zeros stripped on the raw text, then normalized; integers for the numeric check.
- **Function** `looks_like_catalogue_form` — cheap gate (`Ms.` token or zero-padded number) so an ordinary empty search builds no index.
- **Function** `head_codes` / `alias_codes` — authoritative `LIBRARY_CODES` codes for an institution head / prefix (case-equivalent `BnF`/`BNF`); never frequency.
- **Class** `CatalogTables` — heads (from raw call numbers, >= 3 uses), their codes, the stored-side zero table; keeps a reference to its index.
- **Function** `prefix_codes` / `named_prefix` — the codes a removed library prefix names (exactly a `LIBRARY_CODES` code or name), shared by the resolver's prefix rule and T2 (plan `docs/plans/SHELFMARK_PREFIX_SCOPE_PLAN.md`).
- **Function** `in_libraries` — whether a record lies in a named library for the shelfmark looked up: its code, collection provenance per shelfmark (a stored `<head> Ms. <this shelfmark>`, from its call numbers or the NLI-cache strings the index carries (`MetadataManager._get_shelfmark_index` returns a `_ShelfmarkIndex` with `cached_variants`), `Ms.` in any case, zeros ignored), or no csv row.
- **Function** `named_library_exact` — the resolver's exact answer when a prefix named a library and T1 answers exactly: today's exact candidates outside the named library removed, plus the records storing the whole input; empty (= today's answer) when nothing kept carries the numbers. Called by `resolve_system_by_shelfmark` and the restated T1 below.
- **Function** `t1_exact_entries` — the resolver's exact candidates for many inputs, with the prefix rule (`scoped=False`: without it); pinned to the baseline by `tests/test_catalog_shelfmark_real.py`.
- **Function** `resolve_many` — exact stage + union of candidates (D0 unpadded exact within the institution, long form, Mosseri `Moss.` form, rest within the institution, the whole input for a named alias, whole input when none named; Mosseri parent only if empty), one pass for many inputs. `prefix_rule=False` answers as before the library-prefix rule (the real-data gate's comparison).

## shared/catalog_criteria.py

Catalogue criteria (plan `docs/plans/CATALOGUE_CRITERIA_PLAN.md`, rules §6.1): one definition of every
"manuscript feature" for Catalog Browse, "Search only in..." and the API. Must not import
`shared.fjms_service` (which imports it).

- **Constants** `SECTIONS`, `CRITERIA` / `BY_KEY` — sections (FJMS's Hebrew names) and criteria (list / range,
  sources, `catalog_fields` category, `criteria_values` / `criteria_numbers` key, measured-page column);
  `ATTRIBUTES` — the attribute conditions (also used by the 5.1.0 migration); `NOT_RECORDED` (`"_none"`).
- **Function** `clean_criteria` — the canonical list / range shapes; strict (API) or drop-and-report.
- **Function** `criteria_to_params` / `criteria_from_params` — the address grammar of D8
  (`region=!Oriental`, `material=cat:Vellum,_none`, `lines=meas:20..25`, `columns=_none`).
- **Function** `match_criteria` — the matching sys_ids: any record, all except = universe − only, Not recorded
  per source (uncatalogued included), one measured page for every measured range, one catalogue size
  record; raises `CriteriaUnavailable` ('column_missing' / 'corpus_unavailable').
- **Function** `criterion_values` — a list criterion's choices with corpus counts, Unknown last, then Not recorded.
- **Function** `legacy_conflicts` / `criteria_with_legacy_keys` — the API's older keys (`materials`,
  `date_from` / `date_to`) read as Material from the catalogue and Period of copy; refused beside their criterion.

## shared/catalog_numbers.py

- **Function** `parse_number_text` — the catalogue's free-text line / column counts as intervals (ruling D7);
  pinned by `tests/fixtures/catalog_numbers_golden.json`.
- **Function** `copy_span` / `span_label` — a record's copy-date span (ruling D18) and its label (`944–1100`).

## Catalogue criteria on the desktop (PR 1c)

- `desktop/dialogs_filter.py`: **Class** `CriteriaDialog` — "Manuscript features": sections in a list, each
  section's controls beside it, the live total; opened from the Catalog tab, from "Search only in..." and
  (with `sections` / `within`) for the post-search filters. **Function** `migrate_saved_filters` — saved
  pre-search filters as they run today (dates → Period of copy, D18; old measurement bounds dropped, R2);
  `criteria_unavailable_keys` / `drop_unavailable_criteria` — what a 5.0.0 file is KNOWN unable to answer
  (rule 9, K-16); `criteria_chip_texts` — chips via `FjmsService.criteria_chips(cached_only=True)`: on the UI
  thread, labels from the cache only. `CatalogTraitsDialog` and
  `build_script_lists` were removed.
- `desktop/gui_threads.py`: **Class** `CriterionValuesWorker` — a list's values with corpus counts and each
  criterion's coverage, off the UI thread; **Class** `CriteriaCountWorker` — the dialog's live total and "of
  which N not recorded" (signal `counted`, not `finished`); **Class** `CriteriaMatchWorker` — which of a set
  of results' manuscripts the features keep (D20), for the Joins Lab (`matched(tag, ids)` / `failed`).
- `genizah_app.py`: **Class** `_CatalogUncataloguedWorker` — the domain tree's "No catalogue record (N)";
  **Class** `_PostCriteriaWorker` — the post-search criteria's matches among the results, off the UI thread;
  **Class** `_CatalogHandoffWorker` — the scope of "Search / Parallel search in these results", off the UI
  thread (`_catalog_hand_off` / `_catalog_on_handoff_scope`); `_warm_criteria_labels` — the chips' Hebrew
  value labels, read at start-up by **Class** `_FjmsWarmupThread` (`GenizahGUI._start_fjms_warmup`), whose
  end draws the chips again (`_redraw_criteria_chips`);
  `GenizahGUI._catalog_open_criteria_dialog` / `_catalog_set_criteria` / `_catalog_remove_criterion`;
  `_migrate_saved_pre_search_filters` (history and session restores); `_recompute_post_criteria` /
  `_open_measurement_filter_dialog` — post-search filters by the panel's rules
  (`FjmsService.match_result_criteria`, D20).

## Catalogue criteria in the API and MCP (PR 2)

- `web/criteria_models.py`: **Class** `CriteriaModel` — `filters.criteria`, built from the registry
  (`ListCriterion` / `RangeCriterion` per key); shared by `web/search_api.py::FiltersModel` and the MCP
  `SearchFilters`.
- `web/search_api.py`: `FiltersModel._check_criteria` — strict cleaning and the 400 `invalid_combination` for an
  older key beside its criterion; `_resolve_fjms_filters_sync(filters, meta_mgr)` — the older keys read as
  criteria, the corpus (`MetadataManager.corpus_sys_ids`) as the universe; **Route** `GET /api/criteria`
  (`criteria_endpoint`, its own `_criteria_rate_limiter`), 503 `filter_vocabulary_unavailable` when it cannot
  be built.
- `shared/fjms_service.py`: `FjmsService.criteria_vocabulary(universe)` — what `GET /api/criteria` serves,
  built once per corpus under a lock; `_validate_criteria_values` — a list value must be one the catalogue
  records under the chosen source (400 `unresolvable_filter_value`).
- `web/chatgpt_api.py`: `GET /api/chatgpt/criteria`; `web/mcp_server.py`: the `list_manuscript_features` tool
  and `criteria` in `SearchFilters`.

## shared/text_normalize.py

- **Function** `strip_nikud` (Line 49) — Remove Hebrew points and cantillation marks; a maqaf, paseq, sof pasuq or nun hafukha (`WORD_SEPARATORS`) becomes a space, so `על־פי` is two words (2026-12-05).
- **Function** `strip_nikud_joining_words` (Line 66) — the old `strip_nikud` (deletes all of U+0591-U+05CF, joining `עלפי`); only where an index or cache was built with it: Lab fingerprints (`genizah_core.encode_word_shmidman`, Lab tokens), `editions_indexer.search_fold`, `discovery_novelty.normalize_free_text`.
- **Function** `separate_words` (Line 80) — same-length copy with each word separator a space, for tokenizers that report positions.
- **Function** `strip_search_diacritics` (Line 108) — Strip combining diacritical marks, apostrophe variants, and geresh/gershayim from search text.

## shared/background_work.py

Background builds that give way to the user's own work (the desktop's startup, 2026-11-23).
- **Function** `user_work_started()` / `user_work_ended()` — a search worker of the user's runs / ended or parked; called from `desktop/gui_threads.py::_prevent_sleep` / `_allow_sleep`; per thread
- **Function** `yielding()` — context: the builds run in this thread give way (only such a thread ever waits)
- **Function** `checkpoint(wanted=None)` — inside a build's loop: in a yielding thread, wait while user work runs, unless `wanted()`; after `MAX_WAIT` (30 s) once, the thread stops giving way
- **Class** `OnDemandBuild` — a build's lock: `held()` counts the threads waiting, `wanted()` says whether any are (the Shelfmark search index, the CUDL alias index)
- **Function** `fast_switching()` — context: `sys.setswitchinterval(0.0005)`, back to the old value while user work runs and at the end

## shared/fuzzy_profiles.py

Two candidate variations of Fuzzy that only the search recall harness runs (2026-12-06; `docs/guides/SEARCH_RECALL_HARNESS.md`, "Candidate modes"). Off unless `GENIZAH_RECALL_HARNESS_CANDIDATES=1`; no app imports it. `fuzzy-maxshort-v1`'s rule is now Fuzzy's own (`shared/search_engine.py::_fuzzy_spellings`, `FUZZY_RULE_VERSION` 2: a word under 3 letters takes Variants Maximum's spellings), which the candidate runs. Tests: `tests/test_fuzzy_candidates.py`, `tests/test_fuzzy_short_words.py`.
- **Function** `switch_on()` / `active()` / `harness_profile(profile_id, var_mgr=None)` — the switch; the candidate the running search uses (None outside the harness: Fuzzy as it is); a context that runs the searches inside as `fuzzy-maxshort-v1` or `fuzzy-weighted-v1` (`PROFILE_IDS`), refused (`CandidateSwitchOff`) while the switch is off
- **Constant** `HALF_SUBSTITUTIONS` / `HALF_INSERTIONS` / `HALF_DELETIONS` / `WEIGHTED_TIER_SCORES` — the measured confusions that cost half an edit, and the ranking by cost
- **Function** `weighted_budget` / `weighted_costs` — a word's budget in half edits; every spelling within it with its cheapest cost
Tests: `tests/test_startup_work.py`.

## shared/metadata_manager.py

- **Function** `_warn_bridge_import_failed` (Line 37) — Log shelfmark_bridge import failure at WARNING once per process (Gemini LOW).
- **Function** `_parse_cudl_label` (Line 48) — Parse a CUDL canvas label → (folio_num:int|None, folio_side:'r'|'v'|None).
- **Function** `_get_crossref_service` (Line 85) — Lazy accessor for the NLI crossref sidecar service (desktop use).
- **Function** `_get_fjms_service` (Line 102) — Lazy accessor for the FJMS enrichment sidecar service.
- **Class** `_BoundedLRUCache` (Line 137) — Thread-safe, bounded, dict-like LRU.
    - Method `__init__` (Line 148)
    - Method `_evict_locked` (Line 158)
    - Method `__contains__` (Line 164)
    - Method `__getitem__` (Line 168)
    - Method `__setitem__` (Line 174)
    - Method `get` (Line 180)
    - Method `items` (Line 187)
    - Method `keys` (Line 191)
    - Method `values` (Line 195)
    - Method `__len__` (Line 199)
    - Method `__iter__` (Line 203)
    - Method `__reduce__` (Line 207)
    - Property `maxsize` (Line 214)
- **Class** `MetadataManager` (Line 228)
    - Method `_make_session` (Line 229)
    - Method `__init__` (Line 233)
    - Method `start_background_loading` (Line 255) — Start loading heavy metadata resources (CSV, Maps) in background (the web; the desktop's startup queue calls the steps below instead).
    - Method `load_catalogue_now` / `load_oxford_parts_now` — libraries.csv (without the CUDL alias index: `shelfmark_bridge.defer_alias_index`) and the Oxford parts, in the calling thread (`desktop/startup_work.py`, 2026-11-23). `expect_oxford_parts` / `wait_for_oxford_parts(timeout)`: an enrichment of a non-Cambridge manuscript waits for an expected parts load rather than miss its part images.
    - Method `_load_small_caches` (Line 260)
    - Method `_load_heavy_caches_bg` (Line 279)
    - Method `_load_csv_bank` (Line 284) — Load the massive CSV file into memory for instant lookup.
    - Method `get_meta_for_id` (Line 377)
    - Method `get_library_for_id` (Line 413) — Get library code for a system ID.
    - Method `get_shelfmark_from_header` (Line 429)
    - Method `save_caches` (Line 442)
    - Method `get_part_for_folio` (Line 452) — Get the Part ID for a given system ID.
    - Method `get_folios_for_part` (Line 456) — Get all system IDs (folios) belonging to a Part.
    - Method `get_part_metadata` (Line 460) — Get full metadata for a Part (Oxford Neubauer).
    - Method `get_part_images` (Line 464) — Get all images for a Part.
    - Method `is_part_id` (Line 468) — Check if an identifier is a Part ID.
    - Method `parse_part_identifier` (Line 472) — Parse an identifier that might be a Part. Returns (part_id, is_part).
    - Method `get_part_autocomplete_list` (Line 476) — Get list of Parts for autocomplete.
    - Method `get_meta_with_part` (Line 480) — Get shelfmark, title, and Part info for a system ID.
    - Method `_build_file_map_background` (Line 506)
    - Method `extract_unique_id` (Line 523) — Robust extraction of Unique ID.
    - Method `parse_header_smart` (Line 546)
    - Method `parse_full_id_components` (Line 559) — Parse header into components regardless of order or separators.
    - Method `fetch_nli_data` (Line 596)
    - Method `_bounded_cache_get` (Line 639)
    - Method `_bounded_cache_set` (Line 647)
    - Method `_timestamp_cache_recent` (Line 659)
    - Method `_timestamp_cache_set` (Line 670)
    - Method `get_runtime_cache_stats` (Line 679) — Return lightweight cache sizes for the memstat diagnostic endpoint.
    - Method `fetch_iiif_manifest` (Line 690) — Fetch and parse IIIF manifest for physical description, attribution, and image labels.
    - Method `fetch_marc_data` (Line 803) — Fetch and parse MARC XML for bibliography, notes, and extended metadata.
    - Method `enrich_metadata` (Line 979) — Fetch extended metadata (IIIF/MARC), build Image List, and merge into cache.
    - Method `fetch_volume_manifest` (Line 1267) — Lightweight manifest-only fetch for volume switches (no MARC, no FJMS, no crossref).
    - Method `fetch_external_iiif_data` (Line 1282) — Generic handler to fetch external IIIF data.
    - Method `_fetch_single_worker` (Line 1362)
    - Method `_extract_fl_ids` (Line 1492)
    - Method `_resolve_thumbnail` (Line 1501)
    - Method `get_rosetta_fallback_url` (Line 1523) — Construct a fallback URL for Rosetta stream if IIIF fails.
    - Method `_fetch_fl_ids` (Line 1532)
    - Method `get_thumbnail` (Line 1576)
    - Method `batch_fetch_shelfmarks` (Line 1597) — Populate metadata cache.
    - Method `search_by_meta` (Line 1636) — Search for system IDs where the specified field matches the query.
    - Method `_shelfmark_search_catalogue` / class `_ShelfmarkSearchIndex` — the catalogue normalized once for Shelfmark searches (three sorted views: normalized, dotless, tokens), narrowing a query to the records that can match; `_shelfmark_matches` (the old loop's rules) decides over those, so the answer is the loop's. `_shelfmark_scan_catalogue` is the loop itself: the path while libraries.csv loads, and the reference `tests/test_shelfmark_search_path.py` checks the index against.
    - Method `prewarm_shelfmark_search` — builds that index at server start (web/main.py, background) and in the desktop's startup queue (`desktop/startup_work.py`); 9.6 s over the corpus alone (measured 2026-11-23). Its build gives way to a desktop search at checkpoints unless a caller waits for it (`shared/background_work.py::OnDemandBuild`).
    - Method `_normalize_shelfmark` (Line 1767) — Normalize shelfmarks using the canonical module-level function.
    - Method `_iter_shelfmark_sources` (Line 1771) — Yield shelfmark candidates from CSV bank and cached metadata.
    - Method `_get_shelfmark_index` (Line 1789) — Build or return cached pre-normalized shelfmark index.
    - Method `has_shelfmark` — True when the query, normalised (library prefix off, or whole), is a record's catalogue shelfmark exactly: a binary search of the prewarmed `_ShelfmarkSearchIndex.norm_keys`; False until that index is built (never builds it). For the website's go-to boxes (`web/home_query.py::catalogue_has_shelfmark`). Tests: `tests/test_metadata_has_shelfmark.py`.
    - Method `resolve_system_by_shelfmark` (Line 1822) — Resolve a system ID by shelfmark, ignoring dots/slashes/spaces. A prefix naming a library keeps it (`catalog_shelfmark.named_library_exact`). When nothing matches exactly, falls back to catalogue forms (`shared/catalog_shelfmark.py`) before substring options.
    - Method `resolve_catalog_form` / `resolve_catalog_forms` — exact-or-catalogue-form answer for one / many inputs (one index pass), never substring options; `{sys_id, options, selected_shelfmark, total, tier}`. Used by `search_by_meta`'s empty-result fallback and exclusion lists.
    - Method `_get_catalog_tables` — catalogue-form tables tied to the index list object (`is`, never `id()`).
    - Method `get_display_data` (Line 1924)

## shared/nli_metadata_store.py

The parsed NLI MARC / IIIF-manifest answers kept on disk (2026-11-03), one SQLite file beside the NLI image proxy's FL-id store, so an NLI outage does not empty /browse. Read by `MetadataManager.fetch_marc_data` and `fetch_iiif_manifest` through the module (a test can intercept it). Location from the environment on every call; every error is a miss.
- **Function** `metadata_store_get` — the stored answer for (kind, sys_id, suffix) as a `StoredAnswer` (payload, fetched_at, fresh), fresh or not; None when there is none or the sys_id is synthetic
- **Function** `metadata_store_put` — keep a parsed answer; refuses an empty one (`has_content`) and prunes past `NLI_METADATA_STORE_MAX_ROWS`, oldest-fetched first
- **Function** `served_stale` — the answer a caller returns when NLI cannot answer now: the payload with `stale: True` and `fetched_at`
- **Function** `stale_from` — the oldest `fetched_at` among the answers served stale (`enrich_metadata` writes it as `nli_stale_from`; `web/pages/browse.py` shows the date under the image)
- **Function** `metadata_store_prepare` — at web startup: bring the file under the row cap (rows are never dropped for age)
- **Function** `stats` — counters, row count and file size for `/_internal/memstat` (`nli_metadata_store`)

## shared/indexer.py

- **Function** `_tr` (Line 38) — Translate text if current language is Hebrew.
- **Function** `_strip_brackets` (Line 51) — Remove all square brackets from *text*. Mirrors genizah_core._strip_brackets.
- **Class** `Indexer` (Line 56) — Create or update the Tantivy index and keep browse maps in sync.
    - Method `__init__` (Line 58)
    - Method `_extract_position_fields` (Line 62) — Extract position-search fields from content text.
    - Method `_validate_position_match` (Line 90) — Post-filter: validate that a regex match occurs at the expected text position.
    - Method `_validate_line_break_match` (Line 142) — Post-filter: validate that a document satisfies line-break constraints.
    - Method `create_index` (Line 229)
    - Method `_add_continuous_document` (Line 426) — Add an aggregated document (system/part) with boundary metadata.
    - Method `_add_chunked_continuous_documents` (Line 470) — Split a large aggregated document into multiple chunks to avoid massive allocations.

## shared/search_engine.py

- **Function** `_tr` (Line 49) — Translate text if current language is Hebrew.
- **Function** `_set_last_responsa_downgrade` (Line 80) — Record a Responsa downgrade signal on the current thread.
- **Function** `_consume_last_responsa_downgrade` (Line 89) — Read-and-clear the per-thread downgrade signal. Returns None if unset.
- **Function** `_set_last_responsa_downgrade_meta` (Line 106) — Phase 81A — record a structured per-flag cascade outcome.
- **Function** `_consume_last_responsa_downgrade_meta` (Line 117) — Phase 81A — read-and-clear the structured cascade outcome.
- **Function** `_count_unique_chunks` (Line 133) — Count distinct source-chunk contents from a chunk_hits list.
- **Class** `_ChunkPlan` (Line 152) — Per-chunk precomputed plan for search_composition_logic (SEED-011 dedup).
- **Class** `_LabChunkPlan` (Line 176) — Per-chunk fingerprint plan for lab_composition_search (SEED-011 dedup).
- **Function** `_make_flex_spacing_pattern` (Line 203) — Create a flex-spacing regex pattern for a term.
- **Function** `_build_wildcard_regex` (Line 217) — Build a regex pattern for a component with wildcard type.
- **Function** `_add_bracket_variants` (Line 268) — Return bracket-adorned variants of *term* for Tantivy OR expansion.
- **Function** `_query_has_brackets` (Line 293) — Return True if *query_str* contains literal square brackets.
- **Function** `_strip_brackets` (Line 303) — Remove all square brackets from *text*.
- **Function** `_index_has_field` (Line 308) — SEED-006 compat gate: True if *index*'s schema defines *field_name*.
- **Function** `content_search_staleness_messages` (Line 332) — SEED-019 #28: human-readable staleness diagnostics for the SEED-006
- **Function** `make_mark_tolerant_pattern` (Line 378) — Insert optional combining mark matchers between characters of an escaped regex term.
- **Class** `SearchEngine` (Line 404) — Run searches, build queries, and provide browsing utilities.
    - Method `__init__` (Line 406)
    - Method `attach_my_library_tab` (Line 441) — Phase 97 R-01: attach a weakref to the MyLibraryTab for is_searchable gate.
    - Method `close_local_searcher` (Line 450) — Phase 97 R-02 LD-5: close BOTH main + LAB searcher + index handles.
    - Method `close_local_lab_searcher` (Line 464) — Phase 97 R-02 LD-5 (LAB-only variant used by rebuild_lab_index_atomic).
    - Method `_open_local_searcher` (Line 469) — Phase 97 R-02: open LOCAL side-index with atomic-rebuild recovery.
    - Method `reload_local_indexes` (Line 565) — HIGH-1 review fix: reopen LOCAL Tantivy searchers (main + LAB) so newly
    - Method `reload_local_lab_index` (Line 579) — HIGH-1 review fix (LAB-only narrow reload). Reopens self.local_lab_searcher
    - Method `_current_lab_weights_hash` (Line 628) — Compute hash of current LAB weights for D-38 staleness check.
    - Method `_check_local_lab_freshness` (Line 670) — Return True if LOCAL LAB index is fresh; False if stale or missing.
    - Method `rebuild_local_lab_index` (Line 693) — Trigger LOCAL LAB rebuild via LocalIndexer, passing fingerprint helpers
    - Method `_compute_fingerprint_dyn` (Line 736) — Compute fingerprint_dyn for a content string using the given rank map.
    - Method `_compute_fingerprint_static` (Line 742) — Compute static fingerprint for a content string using HEBREW_FREQ.
    - Method `_normalize_text` (Line 748) — Normalize content for the text_normalized field (W5 Option C callback).
    - Method `_query_local_index` (Line 761) — Query the LOCAL side-index. Returns [] if local_searcher is None (D-37).
    - Method `_build_local_result_dict` (Line 858) — Construct a result row from a LOCAL Tantivy doc per D-34 shape.
    - Method `_rrf_merge` (Line 950) — Reciprocal Rank Fusion merger (D-08 Codex P0). BM25 scores from two
    - Method `_build_fl_id_index` (Line 983) — Build FL ID -> (sys_id, page_idx) index from browse_map. Called in background thread.
    - Method `start_fl_id_index_build` (Line 1003) — Start building FL ID index in background. Non-blocking. Not at construction with `SearchEngine(..., build_fl_index=False)` (the desktop), whose startup queue calls `build_fl_id_index_now()` in its own thread. The build reads each header with one compiled `FL(\d+)` (2.75 s over the corpus, was 11.0 s with `parse_full_id_components`, the same index).
    - Method `_build_fl_id_index_thread` (Line 1011)
    - Method `format_snippet` (Line 1020) — Format snippet with highlighted matches, safely escaping HTML.
    - Method `close_index` (Line 1042) — Release Tantivy index and searcher to unlock files (required before rebuild on Windows).
    - Method `reload_index` (Line 1049)
    - Method `index_staleness_report` (Line 1074) — SEED-019 #28: queryable verdict on the SEED-006 ``content_search`` compat
    - Method `_warn_if_local_index_stale` (Line 1105) — SEED-019 #28: log a remediation warning when a freshly-opened LOCAL
    - Method `_load_browse_map` (Line 1120) — Load the browse map, deduplicate it, and persist corrections if needed.
    - Method `_get_or_compute_variants` (Line 1155) — Pre-compute variants at the larger limit for each search term.
    - Method `_build_local_responsa_query_and_regex` (Line 1175) — Build a Tantivy query string + filter regex for a Responsa query, for
    - Method `build_tantivy_query` (Line 1301)
    - Method `build_regex_pattern` (Line 1463)
    - Method `highlight` (Line 1591)
    - Method `_highlight_by_span` (Line 1618) — Return a highlighted snippet around a specific span.
    - Method `_parse_boundaries` (Line 1637)
    - Method `_map_span_to_pages` (Line 1652) — Return page overlaps and primary page for a match span.
    - Method `_get_field` (Line 1684)
    - Method `_get_best_text_for_id` (Line 1690) — Find the first page with meaningful text for a given System ID.
    - Method `parse_query_syntax` (Line 1739) — Parses search syntax prefix from query string (the signs: `shared/search_mode_signs.py::MODE_SIGNS`; no space needed after one).
    - Method `_expand_responsa_component` (Line 1784) — Expand a single ResponsaComponent through the full Responsa expansion pipeline.
    - Method `_build_line_break_regex` (Line 1831) — Build a regex pattern for line-break search.
    - Method `_execute_line_break_search` (Line 1928) — Execute a line-break search using | syntax.
    - Method `metadata_search_ids` — the manuscripts a Title/Shelfmark search is for; the web resolves them in the server process and hands them to `execute_search(metadata_sys_ids=)`.
    - Method `words_occur` — whether every word of a query occurs as a whole word in the open index (one count query, limit 1); the search page's gate for the keyboard-layout suggestion.
    - Method `_execute_metadata_search` (Line 2157) — Search by title or shelfmark via csv_bank. Returns results even for metadata-only records.
    - Method `execute_search` (Line 2234)
    - Method `_deduplicate` (Line 2756)
    - Method `search_composition_logic` (Line 2763) — Scans composition chunks against the index.
    - Method `_record_composition_match` — one verified match of a chunk added to its row (span, page of a whole-manuscript match, snippet, chunk hits); both index loops and shared/composition_phrase.py
    - Method `_composition_match_span` — the span a composition row keeps for a match (may search; touches no row), so shared/composition_phrase.py can find it when the match is verified
    - Method `group_pages_by_manuscript` (Line 3337) — Aggregate individual page results into manuscript-level items.
    - Method `group_composition_results` (Line 3450)
    - Method `get_full_text_by_id` (Line 3554)
    - Method `get_full_manuscript` (Line 3563) — Fetch ALL pages for a system ID, sorted by page number.
    - Method `_get_metadata_only_browse_page` (Line 3585) — Build a minimal browse result from csv_bank for records with no Tantivy text.
    - Method `get_browse_page` (Line 3632)
    - Method `get_local_browse_page` (Line 3730) — Phase 96 NEW-2: LOCAL analog to `get_browse_page` (folio nav for LOCAL files).
    - Method `get_browse_page_by_fl` (Line 3862)
    - Method `get_adjacent_sys_id_by_file_order` (Line 3933) — Returns the next/prev system ID based on the order in Transcriptions.txt.

## shared/lab_engine.py

- **Class** `LabEngine` (Line 39)
    - Method `__init__` (Line 44)
    - Method `_close_index` (Line 81)
    - Method `_ensure_lab_tokenizers` (Line 87) — Register analyzers safely.
    - Method `_reload_lab_index` (Line 98) — Loads index with heavy debug logging.
    - Method `reload_local_lab_index` (Line 124) — Reopen the LOCAL LAB side-index against the current Config.LOCAL_LAB_INDEX_DIR.
    - Method `_current_lab_weights_hash` (Line 171) — Compute hash of current LAB weights for D-38 staleness check.
    - Method `_check_local_lab_freshness` (Line 187) — Return True if LOCAL LAB index is fresh; False if stale or missing.
    - Method `lab_index_normalize` (Line 212)
    - Method `rebuild_lab_index` (Line 215)
    - Method `_create_lab_query` (Line 341) — Helper to construct the Tantivy query object based on settings.
    - Method `_execute_batched_search` (Line 376) — Executes a Tantivy search in memory-safe batches.
    - Method `_get_term_weight` (Line 429) — Calculates importance using User Configurable Stop-Word scores.
    - Method `_calculate_match_metrics` (Line 455) — Calculates score with STRICT FREQUENCY CAP & SEQUENTIAL ORDER.
    - Method `_generate_highlighted_snippet` (Line 597) — Generates a snippet with asterisk markers (*text*) for highlighting.
    - Method `lab_search` (Line 656) — Lab Mode (fingerprint) word search.
    - Method `lab_composition_search` (Line 855) — Scans a composition using Lab Mode.
    - Method `_is_word_too_common` (Line 1474) — Check existing index stats to see if a word is essentially a stop-word.
    - Method `_is_phrase_statistically_weak` (Line 1495) — Returns True if the phrase consists ONLY of extremely common words.

## shared/lab_settings.py

- **Class** `LabSettings` (Line 18) — Manages configuration for the Lab Mode, including scoring weights.
    - Method `__init__` (Line 20)
    - Method `load` (Line 67)
    - Method `save` (Line 112)

## desktop/settings_dialogs.py

- **Class** `LabScoringDialog` (Line 66) — Configuration for Lab Mode Scoring (Advanced).
    - Method `__init__` (Line 68)
    - Method `save_and_close` (Line 151)
- **Class** `TabularQueryBuilderDialog` (Line 167) — Tabular Query Builder for Responsa syntax composition. Its "?" and F1 open Help at `HELP_SECTION` (`tabular`, Help.html's `<h3 id="tabular">` in each language) through the first parent with `open_help_center`.
    - Method `__init__` (Line 174)
    - Method `_setup_ui` (Line 202) — Build the complete dialog UI.
    - Method `_initialize_components` (Line 346) — Create the initial 2 components with distance spinner between them.
    - Method `_create_component` (Line 354) — Create a component card (QFrame with word inputs).
    - Method `_create_distance_spinner` (Line 454) — Create a distance spinner between components pair_index and pair_index+1.
    - Method `_update_add_word_visibility` (Line 497) — Show/hide the + button based on how many word slots are visible.
    - Method `_update_add_component_visibility` (Line 505) — Show/hide the + Component button based on current count.
    - Method `_show_next_word` (Line 510) — Reveal the next hidden word input in the given component.
    - Method `_add_component` (Line 521) — Add a new component (up to max 4).
    - Method `_remove_component` (Line 532) — Remove a component (cannot go below 2).
    - Method `_on_scope_changed` (Line 580) — Toggle distance spinner/modifier visibility based on scope.
    - Method `_on_word_focus` (Line 600) — Handle focus on a word input -- update modifier checkboxes.
    - Method `_update_mod_indicator` (Line 624) — Update the modifier indicator label for a specific word.
    - Method `_on_modifier_changed` (Line 634) — Save modifier state to the active word's data.
    - Method `_on_word_text_changed` (Line 655) — Sync QLineEdit text back to component data and update preview.
    - Method `_update_preview` (Line 667) — Regenerate syntax from current state and update preview label.
    - Method `_clear_all` (Line 703) — Reset all inputs, modifiers, spinners, and components to initial state.
    - Method `_apply` (Line 754) — Generate final syntax and accept the dialog.
    - Method `get_syntax` (Line 759) — Return the generated Responsa syntax string.
    - Method `get_negated_words` (Line 764) — Return list of words marked for exclusion.
    - Method `eventFilter` (Line 769) — Catch focus events on word inputs to update modifier checkboxes.
- **Class** `SettingsDialog` (Line 785) — Modal settings dialog: General, Display, Search, Data, Indexes and About.
    - Method `__init__` (Line 797)
    - Method `_scrolling` (Line 876) — ``page`` in a frameless scroll area: it scrolls when the screen is too short.
    - Method `_fit_to_screen` (Line 884) — The first time: tall enough for the tallest of the scrolling tabs and wide enough for
    - Method `showEvent` (Line 912)
    - Method `refresh_data_summary` (Line 927) — The "Research data" box's lines, read again (``data_manager.settings_summary``).
    - Method `refresh_config_snapshot` (Line 960) — Snapshot config so Cancel can restore it. Taken again each time the
    - Method `_on_cancel` (Line 994) — Restore config snapshot and close.
    - Method `_pref_row` (Line 1000) — A label with its control right beside it.
    - Method `_alone` (Line 1010) — ``widget`` on a row of its own, at the row's start.
    - Method `_build_general_tab` (Line 1017) — What is set once: the language, what happens when the program starts, notifications,
    - Method `reset_to_defaults` (Line 1264) — "Restore default settings...": after a question (``confirm``: tests answer it), every
    - Method `_confirm_reset` (Line 1325)
    - Method `_build_display_tab` (Line 1339) — How the window looks, each applied at once: the menu, the text sizes, line numbers,
    - Method `_set_side_names` (Line 1420) — The side menu's names beside its icons, or icons only: applied and remembered, as its ☰ does.
    - Method `_reading_size_row` (Line 1427) — "Text size in the transcription:" A- A+ and the size: the one size the Manuscript Viewer
    - Method `_set_line_numbers` (Line 1463) — Line numbers beside the transcription: remembered, and Browse's # Lines and gutter follow
    - Method `refresh_display` (Line 1477) — The Display tab's controls as the settings are now: they are also changed outside
    - Method `_build_search_tab` (Line 1501) — The variant search settings (desktop/settings_search_tab.py): filled from the Lab
    - Method `_lab_settings` (Line 1510)
    - Method `refresh_search` (Line 1514) — The Search tab from the Lab settings as they are now (none yet: the tab stays off).
    - Method `save_search` (Line 1521) — OK: the Search tab's settings saved, and the search bar told (GenizahGUI.apply_settings).
    - Method `_open_scoring` (Line 1526) — Lab Mode's Advanced Scoring, over Settings (it saves its own weights).
    - Method `show_tab` (Line 1535) — Bring a tab to the front by its key: 'general', 'display', 'search', 'data', 'indexes', 'about'.
    - Method `_build_data_tab` (Line 1541) — Where the data is kept, the research data, the image cache. Data & Index became Data and
    - Method `_build_indexes_tab` (Line 1598) — The indexes built on this computer: the search index, the letter-level index and My
    - Method `_start_vs_download` (Line 1674) — Start downloading the full visual_similarity.db with robustness checks.
    - Method `_on_vs_download_progress` (Line 1692)
    - Method `_on_vs_download_complete` (Line 1700)
    - Method `_on_vs_download_error` (Line 1710)
    - Method `_build_about_tab` (Line 1718)
    - Method `_show_all_tips_again` (Line 1851) — A round of every tip, from the first; the first is on the strip at once.
    - Method `_ask_data_move` (Line 1862) — "Move to another drive...": the questions (desktop/data_move_ask.py); a move asked for
    - Method `_open_data_manager` (Line 1868)
    - Method `_data_box` (Line 1876) — A framed box of the Data and Indexes tabs, with its title; returns it and its layout.
    - Method `_index_row` (Line 1892) — An index built here: its name and what it is for, and its buttons.
    - Method `_section_label` (Line 1907)
- **Function** `restore_display` (Line 1913) — After Cancel in Settings (``GenizahGUI.cancel_settings``): the main window shows the

## desktop/help_window.py

- **Function** `help_contents` (Line 46) — The sections of ``doc`` as [(level, title, anchor, position)]: each h2, and each h3 after
- **Function** `_anchor_of` (Line 63)
- **Class** `_HelpBrowser` (Line 73) — A QTextBrowser that shows Help.html under the file's own address, from the text it is given
    - Method `__init__` (Line 83)
    - Method `page_url` (Line 88)
    - Method `loadResource` (Line 94)
- **Class** `HelpDialog` (Line 101) — The bundled Help.html, and a short translated notice with the website's Help link when the
    - Method `__init__` (Line 105)
    - Method `go_to` (Line 209) — Show the section or heading ``anchor`` (an id in Help.html) at the top. Back returns to
    - Method `go_home` (Line 220) — The start of Help, its table of contents. Back returns to where the reader was.
    - Method `_fill_contents` (Line 227)
    - Method `_open_entry` (Line 241)
    - Method `zoom_text` (Line 260) — Make the text ``points`` larger (or smaller), within MIN_POINTS..MAX_POINTS.
    - Method `text_zoom` (Line 270) — Points above (or below) the default text size, as A- / A+ and Ctrl+wheel left it.
    - Method `hideEvent` (Line 274)
    - Method `focus_find` (Line 283)
    - Method `_forget_match` (Line 287) — The next Find starts again from the top of what is shown.
    - Method `find_text` (Line 294) — The next (or previous) place the Find box's text appears, from the end again (or the
    - Method `_find` (Line 324)
    - Method `_show_match` (Line 329)
    - Method `eventFilter` (Line 347)
    - Method `_load_content` (Line 360)
- **Function** `show_help` (Line 399) — Help beside the program (2026-12-08): one window, not modal, kept on ``owner`` (the main

## desktop/ui_widgets.py

- **Class** `ShelfmarkTableWidgetItem` (Line 42) — Custom item for sorting shelfmarks by ignoring 'Ms.' prefix and case.
    - Method `__lt__` (Line 44)
- **Class** `CheckBoxHeader` (Line 49) — Custom HeaderView that draws a checkbox in the first section.
    - Method `__init__` (Line 53)
    - Method `get_checkbox_rect` (Line 66)
    - Method `paintSection` (Line 78)
    - Method `mousePressEvent` (Line 105)
    - Method `setChecked` (Line 152)
    - Method `_get_icon_rect` (Line 157)
    - Method `_draw_filter_icon` (Line 173)
    - Method `_draw_star_icon` (Line 202)
    - Method `set_filter_active` (Line 247)
    - Method `set_star_active` (Line 254)
    - Method `event` (Line 261)
- **Class** `MatchCentredSnippet` (Line 358) — A one-line snippet cell: a QLabel at its natural width inside a clipping widget, slid so the `*...*` marks (by colour) are centred in the cell's contents rect, never past either end of the text; `anchor_text` picks the mark to centre on; a mark-less snippet shows its start. The Search tab's Snippet cell.
    - Method `text` (Line 400)
    - Method `slide` (Line 407)
    - Method `changeEvent` (Line 414)
    - Method `resizeEvent` (Line 421)
    - Method `paintEvent` (Line 426)
    - Method `_measure` (Line 431)
    - Method `_place` (Line 462)
- **Class** `ContextSnippet` (Line 477) — The Composition tab's Context / MS Context cells, built from the marked text (bold dark-red marks, unbalanced-marker rules, tooltip, 5 px gap, wheel slides the text); replaced `HiddenScrollArea` (a QScrollArea centred by character share) on 2026-10-23.
    - Method `marked_html` (Line 503)
    - Method `wheelEvent` (Line 516)
- **Class** `ListsTreeWidget` (Line 363)
    - Method `__init__` (Line 364)
    - Method `dropEvent` (Line 374)

## desktop/update_ui.py

- **Class** `UpdateNotificationBar` (Line 38) — A narrow notification bar at the top of the screen.
    - Method `__init__` (Line 44)
    - Method `show_update` (Line 82)
    - Method `on_download` (Line 89)
    - Method `on_dismiss` (Line 92)
- **Class** `WhatsNewBar` (Line 97) — A notification bar showing new features after a version update.
    - Method `__init__` (Line 103)
    - Method `show_whats_new` (Line 137)
    - Method `on_learn_more` (Line 141)
    - Method `on_dismiss` (Line 144)
- **Class** `WhatsNewDialog` (Line 149) — Dialog showing detailed What's New information.
    - Method `__init__` (Line 152)
- **Class** `UpdateProgressDialog` (Line 218) — Shows download progress and handles update installation.
    - Method `__init__` (Line 221)
    - Method `start_download` (Line 280) — Start the download process.
    - Method `on_progress` (Line 308) — Update progress bar with download progress.
    - Method `on_download_finished` (Line 326) — Handle download completion.
    - Method `execute_update` (Line 352) — Run the installer in silent mode (Windows only).
    - Method `on_cancel` (Line 417) — Handle cancel button click.
    - Method `closeEvent` (Line 432) — Handle dialog close event.

## desktop/single_instance.py

- **Function** `restarted_from` (Line 56) — The pid named by ``--restarted-from=<pid>`` in argv, or None.
- **Function** `restart_argv` (Line 68) — The command line that relaunches this app, naming ``pid`` as the copy to wait for.
- **Function** `acquire_instance_lock` (Line 74) — Return (lock, other_copy_running) for ``index_dir``'s app.lock (acquire_lock); taken by the start gate after its own locks.
- **Function** `acquire_lock` (Line 85) — Return (lock, held_by_another_copy) for any lock file: waits for a closing copy, longer for the parent named by ``--restarted-from``; (None, False) when the file cannot be created (2026-12-08).
- **Function** `relaunch_looks_possible` (Line 116) — True when what the relaunch would run is there: the interpreter (or the
- **Function** `request_restart` (Line 140) — Relaunch the app once its event loop has ended (see relaunch_if_requested).
- **Function** `restart_requested` (Line 147) — Whether a restart is requested and still stands.
- **Function** `restart_generation` (Line 152) — A number that changes with every request_restart() and cancel_restart(): what waits for one restart (a move asked for in Settings) is not carried by a later one.
- **Function** `cancel_restart` (Line 157) — Forget a requested restart. Returns whether one was pending.
- **Function** `relaunch_if_requested` (Line 170) — Start the new copy if request_restart() was called. Returns True if one was started.

## desktop/qthread_exit.py

- **Function** `running_qthreads` (Line 48) — Every QThread created from Python whose thread is still running, except this one.
- **Function** `settle_running_threads` (Line 69) — Stop what stops within ``wait_ms``; keep the rest from being destroyed at exit.

## desktop/qt_translations.py

- **Function** `install_qt_translations` (Line 41) — Install Qt's Hebrew translation on `app` when `lang` is 'he' (the Yes / No / OK / Cancel Qt draws itself).

## Phase 145 — Passage-Matching Parallels Search (web beta)

`shared/passage_parallels.py` and `web/passage_assets.py`, added for the
`method='passage'` option on `POST /api/parallels` (see CLAUDE.md's Key
Files list and docs/SEARCH_API.md for the feature). `web/pages/parallels.py`
gained a method selector beside the pre-existing Lab Mode toggle
(`passage_mode` checkbox, `on_passage_mode_change`) but is not separately
indexed here (too large; grep it directly, per this file's existing
convention for `web/pages/search.py` / `web/pages/browse.py`).

## shared/passage_witness_source.py

Turning a WITNESS into searchable text -- pure, dependency-free, and shared by the web page, the public API and the desktop.

Five rules, each of which was a bug on the web first: `witness_sys_id` (the one sys_id pattern, 99- and 97-prefixed), `restore_witness_entries` (a manuscript witness with a sys_id survives a reload WITHOUT its text; anything else textless is dropped), `witnesses_needing_text` (which restored witnesses can be re-fetched -- missing this made them search the empty string and report an honest-looking `0 matches`), `witness_headers_for` and `collect_witness_texts` (a promoted manuscript's text comes from the pages that MATCHED, via their own `raw_header`s -- resolving through `get_full_manuscript` goes via `Config.BROWSE_MAP` and made every promotion fail).

Moved out of `web/pages/parallels.py` when the desktop needed the same rules; the page re-exports them, so its own callers are unchanged.

## desktop/comp_view_filter.py

ONE eligibility rule for the Composition result tree and the Manuscript Viewer (user letter, Tishrei 5787). Qt-free: the host passes a `FilterHost` of lookups, so the rule is tested directly.

`eligible_pages(ms_item, state, host)` is the contract: manuscript-level filters (library, shelfmark, title, printed column, the 3-state printed filter, LOCAL only/hidden and opt-outs, domain exclusions) keep or drop a manuscript with all its pages; the Context / MS Context filters keep only the matching pages, and `cue_only` (marked words, `desktop/passage_cues_view.py`) keeps only the pages with a marked word nearby. `viewer_pages(groups, state, host)` walks the ordered `ViewGroup`s that `GenizahGUI.display_comp_results` records as `_comp_view_groups` -- data, not widgets, so collapsed groups, unexpanded lazy groups and rows a batched load has not drawn are all included. `filter_reason_ids` gives stable reason ids (raw `filter_reason` values kept, e.g. `duplicate_photography`).

Host side in `genizah_app.py`: `_comp_ms_display` (the single display resolver both row builders use), `_comp_filter_state` (freezes the filters and settles the LOCAL no-op rule and chip), `_apply_comp_tree_filters` (the one pass; `_apply_comp_domain_exclusions` delegates to it), `on_comp_item_double_clicked` (builds the viewer list and its category tags), `_comp_filter_summary` (the viewer's frozen filter strip). `ResultDialog.set_results_filter_summary` / `_update_results_context` show the category, a Filters button (the summary is its tooltip) and "Back to results" in the navigation row, only for entries that carry a `category`.

## desktop/widgets/overflow_row.py

One-line rows that never force a window wider than its screen (2026-09-24, low-resolution / 300% zoom). `OverflowRow.add(widget, priority, stretch, short_text=AUTO)`: icons before menus (owner) -- when tight, buttons whose label starts or ends with an icon shrink to it one at a time, least important first (`icon_part`; the label becomes the tooltip, and a label the button's own code changes meanwhile is the one restored); only then does what still does not fit move into a "More ▾" menu, highest priority number first; `PINNED` (-1) widgets always stay, and every widget is squeezed toward its own minimum before anything is cut. Overflow never calls `setVisible` on a widget -- buttons in this app show and hide themselves as metadata arrives -- it parks the widget outside the row, so `isHidden()` keeps meaning "not applicable". `populate_menu_from_buttons` mirrors text / enabled / checked and clicks the real button. `add(..., group="Sources")`: a member that does not fit goes into its group's own menu button, shown where the group sits, instead of More -- the viewer's Bib FJMS, Bib Ktiv, Catalog and Measurements are separate buttons while there is room (Info is never grouped); `overflowed_in(group)` lists a menu's members. `MenuGroupButton` (a button whose members always live in its menu) remains for callers that want that. `explicitly_hidden(w)` distinguishes "hidden by code" from "never shown" (and from Qt's hide-on-reparent). `set_width_cap` limits the row's size hint, for a container that never squeezes its child (a QTabWidget corner widget). Used by the Manuscript Viewer (navigation, actions, community, compact rows), the image viewer's toolbar (`ManuscriptViewerWidget.image_toolbar`) and the export rows.

## desktop/widgets/tab_order.py

Tab order that follows the layout (owner, v10.0.0: in the Search tab Tab went query -> search type -> Search and skipped the Gap field and Focus Search, which are inserted into row 1 after its other widgets; Qt's default order is the order widgets got their parent). `chain_layouts(*layouts)` walks the layouts in order -- a nested layout, or a container widget's own layout, in place -- and `QWidget.setTabOrder`s every widget that takes Tab focus (`widgets_in_layout_order`, `chain_tab_order`). Layout order is visual order in both directions (box and flow layouts mirror in right-to-left), so one chain runs right to left in Hebrew; hidden and disabled widgets stay in the chain and Qt skips them. Used by `GenizahGUI.create_search_tab` (rows 1, 2 and the Responsa row) and `JoinQueryBuilder._retab` (after each new line or OR box). In the same change: Enter in the Search tab's Gap and Exclude Words fields searches, Enter in the Joins Lab's shelfmark box opens it, and Composition's source text passes Tab on (`setTabChangesFocus`). Tests: `tests/test_desktop_search_bar_keys.py`.

## desktop/widgets/side_nav.py

The main window's two menu layouts (owner, 2026-10-24: first a menu on one side of the window, without tick boxes, that also lists the Puzzle, the Joins Lab and Settings; then: the tabs stay, and the side menu is an option). Settings > Menu picks `Tabs at the top` (the default: the tab bar and its corner `OverflowRow`) or `Side menu` (this column on the start side -- right in Hebrew, left in English); `GenizahGUI.set_nav_layout` applies it at once and saves `nav_layout` in config.pkl, `_apply_nav_layout` shows one and hides the other (both are built), and Cancel in Settings puts the restored one back. The Settings dialog now retakes its Cancel snapshot each time it opens (`SettingsDialog.refresh_config_snapshot`): it is built once at startup, and the startup snapshot made Cancel undo settings changed since outside the dialog.

`SideNav.add_section(glyph, label, shortcut)` (exclusive, checkable; `set_current` follows `tabs.currentChanged`), `add_button` (Puzzle, Joins Lab; `footer=True` for Settings, the account, the language switch and the website), `add_separator`, `add_widget` (the version). The current section is highlighted with an accent bar on the start edge; nothing is ever ticked. Expanded shows icon + label; compact, icons with the label as tooltip; ☰ toggles and `toggled(bool)` is saved as `side_nav_expanded`. `fit_to(window_width)` (from `GenizahGUI.resizeEvent`) keeps it compact while the expanded column would take more than `EXPANDED_WIDTH_SHARE` (20%) of the window, and ☰ then opens the entries as a menu. `build_menu(menu, omit=, extras=)` is the one menu builder: icons, labels, the shortcut in QMenu's tab-separated column, the current section bold, no checkable item; the tab layout's ☰ menu (`GenizahGUI._fill_sections_menu`) is built from it, omitting the account, language and website (they are beside it in the tab row) and adding "Move the menu to the side"; `menu_extras` ends the narrow-window menu and the right-click menu, `context_extras` the right-click menu only ("Move the menu to tabs", which the column also shows as its own footer entry, `nav_to_tabs_btn`; owner 2026-10-25). The footer also has A+ / A- (`nav_text_larger_btn` / `nav_text_smaller_btn`, `_step_text_size`), as the tab row has `corner_text_larger_btn` / `corner_text_smaller_btn`. `LayoutProofShortcuts` (installed on the application on Windows): Ctrl+G, Ctrl+F and Ctrl+, also by the physical key (`nativeVirtualKey`), for a keyboard layout whose letter keys type another script; a press a QShortcut took never reaches it. `popup_point(anchor, menu, beside=)` places a menu below a top-row button or beside a side-menu entry, mirrored for right-to-left (QMenu does not mirror an explicit position). Widths are measured from a hidden probe button; a long label is elided at `MAX_EXPANDED`; the entries scroll inside the column. `NavButton.setText`/`text` act on the LABEL and keep the icon. `LinkedButton` (the tab row's `corner_login_btn` and `lang_btn`) copies its text and enabled state to its side-menu twin (`nav_login_btn`, `nav_lang_btn`), so the code that relabels the login button need not know which layout is showing. Ctrl+1..Ctrl+7 (`GenizahGUI._section_shortcuts`) open the sections in either layout; each tab's tooltip names its key. Logged in, the login button reads "<name> ▾" and opens the account menu (`_show_account_menu` / `_fill_account_menu`: Sync lists now, mirroring the Lists tab's button, then Logout) instead of logging out on one click. Tests: `tests/test_side_nav.py`.

## Text size (genizah_app.py, desktop/result_dialog.py)

Owner, 2026-10-24: text size is adjustable in the result lists and the viewer. Two sizes. **The result lists** (`results_table`, `comp_tree`, `catalog_results_table`, `lists_items_table`; `GenizahGUI._results_text_widgets`): one level, `RESULTS_TEXT_STEPS` = +0/+2/+4/+6 pt over the window's font (Normal / Large / Larger / Largest), saved as `results_text_level`; Settings > Text size in result lists (`combo_results_text`) or Ctrl+= (also Ctrl++) / Ctrl+- / Ctrl+0 (`_step_text_size`); `set_results_text_level` applies, saves and syncs the combo, and Cancel in Settings puts the restored level back. `_apply_results_text_level` pins each view's headers to the window's font first (the size set explicitly: an unmodified copy of an inherited font still counts as inherited), sets table rows to `max(the style's height, line height + 10)`, and gives the font to the viewport and to every snippet cell (`_snippet_cells`): under the Composition tree's style sheet Qt passes a font on to neither, and `MatchCentredSnippet` now hands its font to its label on every FontChange for the same reason (`ContextSnippet` re-fixes its one-line height). **The transcription** (Browse's `browse_text`, the Manuscript Viewer's panes): `result_dialog.reading_text_size()`, one shared size saved under `viewer_text_pt` with a `changed` signal, so an open viewer and the Browse tab follow each other; A- / A+ beside Find in both (`btn_b_text_smaller` / `btn_b_text_larger` on Browse), and on the Browse tab Ctrl+= / Ctrl+- / Ctrl+0 size it instead of the lists. Tests: `tests/test_text_size.py`.

## shared/quick_open.py, desktop/go_to_dialog.py, desktop/shortcuts_dialog.py

The desktop Go to box (Ctrl+G or Ctrl+O, owner 2026-10-24 / 2026-10-30; also "Go to..." in the ☰ menu and the side menu). `quick_open_target(text, has_shelfmark=None)` decides what a typed line is, by the website's go-to rule (`shared/search_box_input.py::go_to_kind`, shared with `web/home_query.py` since 2026-11-04) plus two desktop cases: `('sys_id', id)` for either namespace (`ANY_SYS_ID_RE` -- a `97` My Library id is a real document on the desktop), `('fl', 'FL<digits>')` for `FL` and digits, `('shelfmark', text)` for a real shelfmark (the recogniser, or the catalogue check `GenizahGUI._catalogue_has_shelfmark` -> `MetadataManager.has_shelfmark`, whose index `_prewarm_shelfmark_search` builds in a background thread at start), else `('search', text)` -- English words, `Psalm 23`, wrong-layout Hebrew (`dcuk`), a bare number. **"Did you mean <Hebrew>?"** on the Search tab (2026-11-04, as the website's /search): after an Exact/Variants/Fuzzy search over the Genizah index that found nothing (`start_search` keeps `_layout_offer`), `_offer_layout_suggestion` asks `SearchEngine.words_occur` in `_LayoutSuggestionWorker` (a QThread) for `shared/keyboard_layout.layout_suggestion`'s Hebrew; `_on_layout_suggestion_checked` shows `layout_suggestion_label` (a rich-text link inside the results box, where the rows would be: `_install_layout_suggestion` puts it in a layout of `results_table.viewport()`, owner 2026-11-04) unless another run started or New reset it (`_layout_cleared_run`); the click (`_take_layout_suggestion`) runs the Hebrew in the same mode. Tests: `tests/test_desktop_layout_suggestion.py`. `GoToDialog` asks for the line, with a completer of its own on the window's `shelf_completer` model and settings (`_own_completer`: a QCompleter serves one widget at a time, and the borrowed one was left attached to nothing, so typing in Browse's shelfmark field crashed); under it, the last ten manuscripts opened (owner, 2026-10-25; `GenizahGUI._go_to_recent_items`: Recently Viewed, one row per manuscript), narrowed by typing, Down/Up from the box to pick one, and `choice()` is `('recent', item_id)` when one is highlighted -- opened by `_open_recent_item` through `_browse_open_list_entry`, the path Browse's own Recently Viewed list takes. The hint no longer names FL numbers (owner: nobody types one); the routing still takes them. `GenizahGUI.go_to` acts on it: Browse with only that one field filled (`browse_load` reads all three, so a leftover number would compete), or the Search tab with the words, starting the search unless one is running. With it, F1 (`open_help_for_current_section`: Help at the section in front, `_SECTION_HELP`), Ctrl+, (Settings) and Ctrl+F (`_focus_section_field`, `_SECTION_FIND_FIELD`); Help is also an entry of the menus. Displayed keys go through `side_nav.ltr()`: in the Hebrew UI an unmarked "Ctrl+," shows as ",Ctrl+". In the tab layout the ☰ (`corner_menu_holder`) is the QTabWidget's TopLeftCorner widget -- the start edge, mirrored in Hebrew -- no longer the first item of the corner row. **The cursor in the search box** (owner, 2026-10-30): at launch (`_focus_on_launch`, right after `init_ui`, so typing works while the index loads; after the restore `_refocus_after_restore` selects the restored words unless the user typed or pasted there -- `_typed_since_launch`, from `textEdited`, since the prefix handling's `setText` clears `isModified()` -- opened another section -- the section in front as the restore began, so the session's own saved section still gets its box -- or moved the cursor meanwhile), on Ctrl+1 .. Ctrl+7 (`_open_section`; a click on a tab leaves the cursor where it was, so Space still pages the results) and on Ctrl+E as well as Ctrl+F; on Browse by Shelfmark with no manuscript open (`current_browse_sid` None) the field is the shelfmark box, not Find; in PGP Tags mode it is `tag_search_combo`. **The cursor in the results** when a search with results ends (`on_search_finished` and `_on_tag_search_results` -> `_focus_results_after_search`, not on a session restore): only on the Search tab, only with a shown row (`_first_shown_result_row`; `_fill_first_results_page` looks again), and only while the cursor is where the search was asked for (`_focus_at_search_start`, kept by `start_search` and `_execute_tag_search`, and by `_restore_regular_search_from_state` for a history snapshot it shows; a search that waits for the filter lookup keeps its place apart in `_deferred_search_focus` -- set by `start_search`'s deferral and by a history entry's queued re-run -- which `_run_deferred_after_filter` hands to the search it starts, so a search still running keeps its own; read through `_window_focus`, None for the tests' stand-in windows); the current cell is set to the first shown row and a column other than `COL_CHECKBOX` (Qt would make the check box current, where Space ticks); `_all_terms_after_completion` gives the box back when the filter hides every row. **The keys of the result lists** (owner, 2026-10-30; `eventFilter` -> `_results_table_key`, `_lists_table_key`, `_comp_tree_key`, `_comp_text_key`): Space ticks the Search result (Ctrl/Shift+Space nothing; Space no longer pages), Enter opens (`_enter_action`), Ctrl+Enter or Ctrl+B opens in Browse (`_open_action`), Ctrl+A ticks all or none; Ctrl+Enter in Composition's text runs it; Esc on the Search tab stops a search (`_search_stop_key`). **Manuscript Viewer keys** (`ResultDialog._install_shortcuts`): Ctrl+arrow result, Ctrl+Shift+arrow manuscript (mirrored in Hebrew, `arrow_keys`), Ctrl+PgDown/PgUp image, Ctrl+B, Ctrl+F, text size; Browse by Shelfmark the same image and manuscript keys (`_browse_keys`). Key names in tooltips and the card through `key_label` (Hebrew names for arrows and Space, read right to left). **The keyboard shortcuts card** (`ShortcutsDialog`, Ctrl+/, "Keyboard shortcuts" in both menus and the ⌨ button beside A− in the tab layout's corner row, `open_shortcuts`): `SHORTCUTS` lists every key, checked both ways against the keys `init_ui` binds. Ctrl+O, Ctrl+E and Ctrl+/ also answer to the physical key (`LayoutProofShortcuts`; `/` is VK 0xBF). Tests: `tests/test_quick_open.py`.

## desktop/help_button.py

- **Function** `help_owner` (Line 26) — The main window that opens Help: the first of ``widget`` and its parents with
- **Function** `open_help` (Line 40) — Help at ``section`` (an id, or a function returning one), from ``widget``'s main window.
- **Function** `help_button` (Line 47) — The orange "?" opening Help at ``section`` from ``widget``'s main window (``widget`` is
- **Function** `help_key` (Line 60) — F1 in ``window``, a window of its own, opening Help at ``section``.

## Saved searches, window size, Composition tooltips (genizah_app.py)

Owner, 2026-10-25. **Saved searches:** each row of the Search and Composition Search history menus (`_fill_history_menu`, `_add_history_menu_item`) has a ☆ (`history_star`; the row's widgets are found by object name, `history_label` / `history_star` / `history_delete`, for the hover highlight). `_set_history_saved` -> `shared/session_persistence.set_history_pinned(search_type, index, pinned)` sets `pinned` on the entry in `search_history.json`; saved entries are listed first under "Saved searches", `add_history_entry`'s limit counts only the unsaved ones, and `clear_history(..., keep_pinned=True)` (the menu's Clear) keeps them. Rows keep their index in the stored newest-first list, which is what star and delete act on. **Window size:** `save_window_geometry` (closeEvent, once the close goes ahead) keeps `saveGeometry()` as base64 under `main_window_geometry` in config.pkl; at start `restore_window_geometry()` puts it back (Qt moves an off-screen window onto a screen), else the window opens maximized as before. **Composition tooltips** in plain words (what each setting does and which way to turn it); the recursive button's follows its label (`_recursive_tip`). Tests: `tests/test_saved_searches.py`.

## desktop/settings_search_tab.py

Settings, Search (2026-12-08): the variant search settings, the Search Settings window until then (the ⚙ beside the search box opens Settings at this tab, `GenizahGUI.open_search_settings`).
- **Class** `SearchSettingsPanel(open_scoring=)` — the tab's page: the defaults, the variants (`rb_levels` / `rb_slider`, the default level box or `slider_variant_pairs`), and "Advanced variant settings..." (`open_advanced`: `advanced_dialog` holds the short words, changes per word, aggressive mode, the pair list, custom pairs and "Advanced Scoring..."; its Cancel puts back what it showed); off until `load(settings)` fills it from the Lab settings (each time Settings opens, `SettingsDialog.refresh_search`); `save()` writes them back and saves them, on OK only (`GenizahGUI.apply_settings` → `_after_search_settings_saved`); `show_pairs()` opens the pair list for the levels or the slider's count; "Advanced Scoring..." opens `LabScoringDialog`
- **Function** `parse_custom_pairs(text)` — `{"ק=א": True}`, one per line with `=`
- Defaults (2026-12-08): `SEARCH_MODES`, `VARIANT_LEVELS`, `COMP_METHODS`, `COMP_MODES`, `PASSAGE_AXES` (the window's own boxes, in their order); `DEFAULT_KEYS` (config.pkl `default_*`, written on OK only when changed: `load_defaults`, `defaults_to_save`); `LAST` ("As last used") for the method and the letter-level options, which follow the last session otherwise. **Function** `start_defaults(config, catalog=)` → the set ones, for `GenizahGUI._apply_start_defaults`, which `_restore_session` runs when it replays nothing (before `_honour_deferred_comp_method`). New (`_reset_search`, `_reset_composition`) keeps the mode. Tests: `tests/test_settings_search_defaults_qt.py`
- Tests: `tests/test_settings_six_tabs_qt.py`

## desktop/variant_pairs_dialog.py

"Pairs at each level..." (2026-12-08): the pairs each variant level uses, from `shared/unified_variants.py::UNIFIED_VARIANT_PAIRS`, with the calculated variant frequency of each (its count over all the counts).
- `LEVELS` — Basic 30, Extended 70, Maximum 150 (the search bar's buttons); `FIRST_SHOWN` 6
- **Function** `sections(use_slider, pairs_count, pairs=)` → `Section`s: each level's pairs (numbered in the whole list) and the share the pairs up to it cover, or one section for the slider
- **Class** `VariantPairsDialog(parent, use_slider=, pairs_count=)` — each section's first pairs, "… N more" opens the rest ("Show fewer" closes it); 2↔1 marks a two-letters-for-one pair
- Tests: `tests/test_settings_six_tabs_qt.py`

## desktop/settings_ask_again.py

Settings, General (2026-12-08): the startup questions answered "Do not ask again", asked again.
- **Function** `answered(config)` — which of the research data setup (`first_run_data.DECLINED_KEY`) and the letter-level offer (`passage_offer.NEVER_KEY`) are answered so; telemetry's re-ask is not among them (its checkbox is the way back)
- **Function** `ask_again(save)` — clears both
- **Class** `AskAgainRow(muted=, load=, save=)` — how many, and "Ask again" (off when none); `refresh()` from `SettingsDialog.showEvent`

## desktop/startup_tips.py

One tip at each start (owner, 2026-10-25), in a strip under the notice bars (`TipStrip`: Show me, Next tip, Don't show tips, x). The 55 tips are the owner's (English in `TIPS`, Hebrew as each text's TRANSLATIONS entry; `**bold**` = a name on screen, `tip_html` renders it with the language's direction mark), in the owner's order: the strongest five first. `next_tip(seen, used)`: the first tip not shown and whose feature is not in use. Kept in config.pkl: `tips_seen`, `features_used` (`mark_used`, written once per feature), `tips_starts` (the first start shows none), `tips_closed_in_row` (five closes turn the tips off), `tips_off` (the strip's button; Settings > *Show a tip when the program starts*). The window: `GenizahGUI._maybe_show_startup_tip` (1.5 s after startup; not beside What's New, the telemetry re-ask or the update bar), `_show_next_tip`, `_tip_show_me` -> `_run_tip_action` (opens the section and rings the control with `_flash_widget`, an overlay frame), `_tip_invitation` (a tip that needs the letter-level index or an account: its button builds the index, `_maybe_offer_passage_build(explicit=True)`, or opens the login). Features in use: `_TIP_WIRES` / `_wire_tip_signals` (one widget's signal), `startup_tips.mark_used(...)` at the other call sites, and `_tip_derived_features` (search history, lists, My Library, settings). Tests: `tests/test_startup_tips.py`.

## desktop/widgets/shelfmark_tree_picker.py

The desktop "Pick from the shelf" (shelf tree picker PR 3; plan D1, D10, §10.4): `pick_from_shelf(parent, service, start=None, title=None)` opens `ShelfPickerDialog` (modal) and answers `{sys_id, shelfmark, placement_id}` or None; `start` is a `sys_id`, a placement id, a node id or a typed prefix (`shared/shelfmark_tree_view.py::start_at`). It draws `shared/shelfmark_tree_columns.py::load_view` and nothing of its own: three node columns (`_NodeColumn`: title, filter, a name | count table whose names wrap, never cut, "Show more"), the chosen node's shelfmarks (`_LeafPanel`: a wrapping grid in 3, else 2, else 1 columns as wide as the longest shelfmark shown, `leaf_columns`), the breadcrumb (`_LinkButton`, Enter and Space press it). Loads run off the UI thread one at a time (`_Loads` / `_Job`, children of the application); a request while one runs replaces the one waiting and a result is drawn only when no newer request was made; a row's path begins as the lists on screen were drawn (`_drawn_path`), and a double click is one click (its second press and release never reach the list). A filter's text is the list's filter at once, its load waits 250 ms (`_FilterBox`); a filter or "Show more" draws only its own list (`_draw_lists`), so the box keeps the caret; each list keeps its scroll by its filter key. Names are written in their own direction (`own_direction`: LRM / RLM marks, the web's `dir="auto"`), in Hebrew where the tree has a Hebrew name and the interface is Hebrew. Round 3 (DX19-DX28): a click chooses a shelfmark (`_select`: shown chosen, the details pane asked, the act button on) and `act_button` takes it (`act_label`: "Open" for the hosts that open manuscripts, the host's words elsewhere, default "Select"; `ShelfPickButton(act_label=)`, Share a Discovery "Add"); a double click and Enter are the button (`_pick`), Space chooses. `ShelfAction(key, label, keep_open, handler)` buttons beside it (`actions`, `action_buttons`, `_run_action`: on the shelfmark chosen or the ticked ones read off the UI thread, which stay ticked); `outcome()` is `('open', selection)`, `(key, entries)` or None, which `pick_from_shelf_or_several` (switch optional) answers. `node_boxes` keeps node boxes and the old hint for the exclusion pickers (`desktop/dialogs_filter.py`); elsewhere a whole node is "Select all" only. `_DetailsPane` (`details`): thumbnail, shelfmark, other shelfmarks, title, `preview` (small, in its own direction), the `facts` lines and links; `item_details` (with `page_texts`) drawn first, then the community's joins (`add_joins(..., 'community')`) and comments count (`_community_facts`, through the window's corrections client: `get_connected_fragments_by_id`, `get_document_stats`) with the facts drawn again, and `_thumbnail_image` (NLI through its circuit breaker, a QImage made on the worker), each in its own `_Loads`, a newer click winning; closing waits for the local read only; hidden under `DETAILS_MIN_WIDTH`. `_filler` keeps the columns at the start edge while no shelfmarks are shown. Round 4: `_LeafPanel` lays the shelfmarks out in `flow_width()` (the view's width less a scroll bar's, as QListView takes it whether the bar shows or not; measured on the viewport, the columns looped as the bar came and went, and one column put the first shelfmark a line down) with rows `line_height()` tall (a node column's one-line row); `box_palette` gives an unticked box in the lists (`_RowDelegate`) an outline that shows on a dark theme (Fusion draws it in the window's colour, darkened). The pane (round 4) is labelled fields in a scroll area: the shelfmark, "Other shelfmarks" and "Title", a read-only `textbox` (QTextEdit, `TEXT_LINES` high) with `details['text']`, each page as stored under "Page N" in the text's own direction (`_direction_of`), the `field_lines` (bold label, plain value, `_field_html`), the joins (`_draw_joins`: a row a partner, its box `join_boxes` where the picker can choose several, ticking it as the lists do through `ShelfPickerDialog._tick_partner`, with the shelfmark the pane shows (first), the switch turned on first; its shelfmark a link, `join_links`, to `ShelfPickerDialog.reveal`: `_request(first=True, start=, reveal=True)`, the filters cleared, then `_show_revealed`; a partner without a place on the shelf, `place_leaf`, is plain text) and the labelled links. The rows' signs: the module hook `signs` (`shared.shelfmark_tree_signs.shelf_signs()`, set by `GenizahGUI._on_shelf_tree_opened`) loads off the UI thread when a picker opens (`_load_signs`, `_signs_done` -> `show_signs` on the columns and the grid); a row's signs are its item's `_SIGNS_ROLE`, drawn by `_RowDelegate` at the row's end side (`SIGN_MARKS`: the results' green "PGP", a document icon for a scholarly transcription, a link mark; `_draw_signs`), the grid keeping their room (`signs_room`) before they come, and named in the tooltip (`_with_signs`, `signs_text`). Tests: `tests/test_shelf_picker_desktop_round4.py`. The breadcrumb keeps each language's arrow (a QLabel holding only the arrow is not mirrored; `CRUMB_SEP` is the web's). Module hooks set by `GenizahGUI._on_shelf_tree_opened`: `title_of` (`_shelf_title`, the tooltips through `load_view(title_of=)` and `leaf_tooltip`), `catalogue`, `page_count_of`, `page_texts_of` (`_shelf_page_texts`), `community`. Hosts: `GenizahGUI.open_shelf_picker` ("Open", `_shelf_open_actions`: Add to List `_shelf_add_to_list` with the list's 2,000 by `take`, Add to Puzzle -> `_shelf_outcome` -> `_shelf_add_to_puzzle` -> `PuzzleCanvasWindow.take_entries_from_shelf` (`_shelf_ready` first); its tick limit is the choice alone, `_shelf_choice_limit`), `_open_shelf_anywhere` (Ctrl+W, in the shortcut table, `LayoutProofShortcuts` and the keys list), Go to (`GoToDialog(shelf_options=)`: the window's `_shelf_picker_options`, Browse's picker with its switch since round 4; a `QToolButton` at the end of the box with Ctrl+W of its own; `choice()` `('shelf', selection)`, `('puzzle', entries)` or `('opened', sys_ids)` once the switch's confirm opened several). Tests: `tests/test_shelf_picker_desktop_round3.py`. Limits when ticking: `ShelfPickerDialog(limit=)` (a `shared.shelfmark_tree_limits.SelectionLimit`; `pick_several_from_shelf` and `pick_from_shelf_or_several` pass it on) makes each change on a copy and keeps it only when `limit.refusal(before, after)` allows it, saying `refusal_message` otherwise (removals always pass); a node too big to tick whole (`SelectionLimit.node_too_big(node, scope, service)`: its box by all its manuscripts, "Select all" over a node with volumes by its own; a drawn count through `too_big(count)`, `count_too_big`) is refused before its manuscripts are read, and its box and "Select all" are off with "Too many to choose here (up to {n})" unless it is ticked whole; after a confirm that left some, the note says which limit kept them (`_limit_reason`). The chips and the confirm's label are `chip_name` ("CUL T-S 32") through `chip_namer`, the manuscript's own code from `library_code_of` (set by `GenizahGUI._on_shelf_tree_opened` to `_shelf_library_code`, `MetadataManager.get_library_for_id`). `shelf_tree_service()` the desktop's switch (`SHELFMARK_TREE_ENABLED` AND the file opened and checked; never opens it), `ShelfTreeOpener` opens it once off the UI thread at start, `LiveToolTip` writes a tooltip as it is about to show. Hosts in `genizah_app.py` (`GenizahGUI`): `btn_browse_shelf` beside Go and `browse_shelf_place` (library › collection › volume, each opening the picker there, and "7 of 279"), both absent until `_on_shelf_tree_opened` finds the tree; `_sync_browse_shelf_place` (from `_sync_browse_cite_button`, which every change of manuscript calls; the placement a pick or a step asked for, `_browse_shelf_want`, kept while the manuscript stays); `open_shelf_picker(start)` -> `_browse_open_shelf_pick` -> `_browse_open_field('sys_id', ...)`, the path a typed system number takes in Go to; Browse's one shelf button (DX16): `open_shelf_picker` opens `pick_from_shelf_or_several`, one dialog with the switch "Open more than one" in its header (`ShelfPickerDialog(switch_label=)`, off at every opening) that changes the mode in place (`_set_mode`): the multiple-choice parts (chips, count, Clear, Save as a list, confirm) are built and hidden while single, each node column's table takes or drops its box column (`_NodeColumn.set_mode`), the lists are drawn again from the view on screen at the same path, and an answer asked for in the other mode is not drawn; not while a confirm or a save is under way; the several mode is the Reading Desk's kept choice (purpose `reading_desk`), confirmed by `_browse_open_several_from_shelf`: a desk open or a manuscript shown -> `_browse_rd_take_from_shelf`; nothing shown -> the first opens through `_browse_open_shelf_pick` and the rest join it on a desk (`opened=1`: 12 new in all), one alone just opens, a first that did not open takes nothing; every single-choice host but Go to has no switch (tests: `tests/test_shelf_picker_desktop_browse_switch.py`); `navigate_manuscript` keeps its Oxford Part walk and then follows the shelf (`_browse_shelf_step`: `step_from` from the placement shown), else the file order; `browse_navigate` asks the page with `allow_cross=False` and past a manuscript's first or last page crosses in `_browse_cross` (the Part's next folio or Part, else the shelf, else the old `allow_cross=True` call), landing on the first page going forward and the last going back (`_browse_endpoint_page`, inside the destination's NLI volume); a manuscript without transcription pages does not cross. `_browse_ms_tooltip` says where previous / next lead. `desktop/go_to_dialog.py::GoToDialog(shelf_service=, shelf_start=)` adds the picker's button; `choice()` is then `('shelf', selection)`. Packaging: the tree is not in the installer (decision 0013); it is downloaded through the signed data list, and `scripts/build_data_manifest.py` runs `verify_shelfmark_tree_sidecar.py --leaves-from-meta` before it is published. Tests: `tests/test_shelf_picker_desktop.py`. Views (2026-11-22, `shared/shelfmark_tree_rows.py`): `_LeafPanel` holds a stack (`stack`: `grid` the list as before, `table` with the results table's columns and badges, `TABLE_MARKS`, `TABLE_WIDTHS`, and `gallery` in icon mode, `_TileDelegate`, in the Join Workbench's sizes, `card_sizes()`); the switch in its header (`view_buttons`, `size_box`, `set_view` / `set_size`, kept by `save_view_choice` in the app's settings, `STORAGE_KEY`; `load_view_choice`). In the table and the thumbnails only the last node column is shown (`shown_columns` in `_draw`; `_draw_lists` only while the folding is `_folded`); `_view_changed` draws the dialog again. Every item holds its leaf (`_ROW`, every table cell too); the dialog's double click, Enter / Space and focus go through `leaf_at`, `current_leaf`, `active`, `viewports`, `views`. The table's details: `_request_rows` (`row_details` on one `_Job` at a time, `wanted`; `_rows_finished` asks again for what is still missing), `_row_details` by sys_id, `fill_details`. The thumbnails: `queue_visible` (the tiles in sight, after `THUMBS_DELAY_MS`) into `_ThumbPool` (`THUMBS_AT_ONCE` application threads; `stop()` from `done()` waits for none and delivers nothing), `_thumbs` by sys_id, `_THUMB_ROLE`. Thumbnails fetched once a run (`cached_thumbnail` / `keep_thumbnail`, `THUMB_CACHE_SIZE`; the dialog's `known_thumb` / `thumb_known` shared by the pane and the gallery). Every table column resizable (`fit_table` first, the reader's widths kept in `_table_widths`); a row is selected through its current cell (`selectRow` loses it right to left). `_thumbnail_image` records NLI's success only for bytes that decode as an image. Tests: `tests/test_shelf_picker_desktop_views.py`. Round 5 (2026-11-25): the header's `details_button` ("Details", `_details_toggled`, kept by `save_details_choice` / `load_details_choice` under `DETAILS_KEY`) hides the pane (`_show_details_pane`); a click while hidden only notes the shelfmark (`_DetailsPane.pending`), read when shown. Extra large (`xl`, `CARD_SIZES['xl']` in the Join Workbench, which asks NLI at 600 for it); the tiles ask at `FETCH_WIDTHS` by size (`_LeafPanel.fetch_width`; Large 600, Extra large 800), the run's cache keeps each picture's width (`cached_width`, `keep_thumbnail(sys_id, image, width)`: a narrower one never replaces a sharper one), `thumb_sharp` decides what the gallery asks for again, `_ThumbPool(width=)`. The pane's joins: `joins_all`, a tristate `_AllBox` before the caption (all / some / none by `_sync_all`; a click, `_all_clicked`, ticks all, or none when all are; with two partners or more) -> `ShelfPickerDialog._tick_partners`, one `_change`. The thumbnail is placed in the list by its NLI id (`_pages_done`, `shared/shelfmark_tree_details.py::image_index`, `_thumb_page`; none: the list's first is fetched in its place). The page arrows are the style's arrows (`setArrowType`, on left-to-right buttons: text arrows are a mirrored pair). The picture is `_ZoomImage` (a `QScrollArea` acting as the old QLabel: `clear`, `setText`, `pixmap`; `set_image(image, keep_zoom)`, `zoom_by` from `zoom_in` / `zoom_out` and the wheel at the pointer, drag to pan, double click `reset_zoom`; `zoomed` -> `_DetailsPane._zoomed`, which asks once for the page at `SHARP_WIDTH` 1,200 (`_sharp_loads`, `_sharp`, `SHARP_CACHE`) and swaps it in at the same zoom); `image_bar` holds `page_nav`, the rotate buttons (`_ZoomImage.rotate_by`, `rotation`, `_shown`: kept across pages, reset by `clear`) and the zoom buttons. Enter in the multiple choice: `_enter_several` (the confirm). S: the switch. The keyboard (owner, 2026-11-25): `_list_key` from the dialog's `eventFilter` (a column's arrow forward `_open_row` / into the next list, back `_focus_before_column`; Ctrl + an arrow `step_page`, mirrored in Hebrew; + / - / 0 the zoom; `_view_key`: 1 / 2 / 3 `set_view`, [ / ] `set_size` by Windows' virtual key first), Tab / Shift+Tab round the lists alone (`_shown_lists`), `QShortcut`s Alt+D (`details_button`), Ctrl+F (`_focus_filter`) and F6 / Shift+F6 (`_leave_lists`: the field after / before the lists, the filters passed by; from outside, back to `_last_list`), `_FilterBox.escape_to` (Esc, and Tab through `event()`, back to its list); the tables' `setTabKeyNavigation(False)`. The pane's images: `page_nav` (`page_prev`, `page_label`, `page_next`) when `page_image_urls` (`_pages_loads`) finds more than one; `step_page`, the next one prefetched (`_prefetch`, `_ask_page`, one `_page_loads`), `_image_at` the fetch, the pages kept (`PAGE_CACHE`). Tests: `tests/test_shelf_picker_desktop_round5.py`.

The quick look (2026-11-25): `_QuickLook`, a frame over the whole dialog (`ShelfPickerDialog.look`), opened
by Q from a list (`quick_look`, `_leaf_in`) or the pane's `look_button`. It shows the picture at hand, then
the page at `look_width` of its place (NLI's image server, `page_image_urls`), the next image and the next
shelfmark's first fetched ahead (`_ahead`), a zoomed copy at `look_sharp_width`; it keeps 30 pictures by
`image_key` and width. Its keys (`keyPressEvent`): arrows the list's shelfmarks, Ctrl + arrows / Up / Down the
images, Home / End, + / - / 0, R / Shift+R, Space, Enter, Esc / Q. Past the list's ends `step_leaf` asks
`ShelfmarkTreeService.neighbours` (off the UI thread, `_step_done`). Closing (`_look_closed`) chooses the
shelfmark seen last in the list (outside it: `reveal`). `key_tip` / `arrow_keys`: the tooltips' keys. `_tile_url`: a tile's
address (a microfilm's middle image); `_load_image`: `(image, settled)`; a fetch that failed for now is `NOT_COME`, asked for
again by `_retry_thumbs` (`THUMB_RETRY_S`, `THUMB_TRIES`; `tests/test_shelf_picker_desktop_nli_images.py`). `_ZoomImage(None, None)` is the resizable form. Tests:
`tests/test_shelf_picker_desktop_quicklook.py`.

Multiple choice (PR 4, plan §10.13, the web dialog's): `ShelfPickerDialog(..., mode='multi', purpose=, on_confirm=, confirm_label=, store=, lists_mgr=, on_list_saved=)`, opened by `pick_several_from_shelf(parent, service, *, purpose, on_confirm, store, ...)` (True when the host took everything). The choice is a `shared/shelfmark_tree_selection.py::Selection` (its logic is not repeated here): a box on every shelfmark (grid items with a check state, not user-checkable) and in a narrow first column of every node column below the libraries (a click on the box ticks, on the name opens; Space ticks, Enter opens), "Select all in <node> (N)" (`_LeafPanel.whole`, `scope_for`), a chips bar (`_ChipsBar`, `_Chip`: one line in the order chosen, a node's chip with its count, at most `CHIPS_DRAWN` drawn, the rest behind "+N more", which opens `_AllChipsDialog` with every chip), a running count, Clear, Save as a list (`lists_mgr.create_list` + `add_items_bulk(source='shelf')`, then `on_list_saved`) and the confirm. A change is made at once on the UI thread, in order (`_change`), kept in the store, and what the boxes show is read off the UI thread from a copy (`paint_state`, a second `_Loads`; only the newest answer is drawn); a confirm resolves a frozen copy off the UI thread (`resolve_entries`), then `on_confirm(entries, label)` answers None (took all), the ids it took (the rest stays chosen) or `STAGED` (taken into the host's own step: the picker closes and the choice stays kept until the host consumes it; `on_staged` receives what was chosen again meanwhile, which the host must not consume); anything chosen while the host works stays chosen (`_since`, the web's rule), and a failure keeps everything. On opening a kept choice is pruned against the tree as it is now, adopted only when nothing changed meanwhile. `SelectionStore` (D12): one choice per purpose, `load` (a broken value is an empty choice), `save`, `consume(purpose, ids, service)`, `to_state` / `load_state` for the session file; `GenizahGUI._shelf_selections` (saved as the session's top-level `shelf_selections`, read back in `_apply_persistent_session_preferences` whatever the restore mode). Tests: `tests/test_shelf_picker_desktop_multi.py`.

## desktop/widgets/shelf_pick_button.py

The "Pick from the shelf" button of the desktop hosts beyond Browse (shelf tree picker PRs 5-7, desktop half): `ShelfPickButton(parent, on_pick, start=lambda: None, text=None)`, a 📚 button shown only while `shelfmark_tree_picker.shelf_tree_service()` answers (`tree_state().changed`, emitted by `GenizahGUI._on_shelf_tree_opened`, shows one built before the tree opened); a click opens `pick_from_shelf` at `start()` and hands a corpus pick (`corpus_pick`: never a LOCAL `97` id) to `on_pick`. Hosts, each pick going where the host's typed path ends: the Reading Desk toolbar (`GenizahGUI.btn_rd_shelf` -> `_browse_rd_add_from_shelf` -> `_browse_rd_add_resolved`, which the typed box ends in too); the Puzzle (`PuzzleCanvasWindow.btn_shelf` -> `_add_from_shelf` -> `_add_resolved_shelfmark`, whose cached folio now keeps an external image's address, provider and page as `GenizahGUI.add_to_puzzle` does; disabled while a typed lookup runs); the Join Workbench's cold-start row (`btn_coldstart_shelf` -> `_cold_start_from_shelf` -> `set_anchor(_anchor_from(sid, shelf))`, the dict the typed and list paths build); the Joins dialog's fragment B (`btn_frag_b_shelf`, several at once since DX15, below; one pick -> `_set_fragment_b(shelfmark, sys_id)`, the text first and then the id, which typing forgets; the list's pick goes through it too); Share a Discovery's references (`btn_shelf_pick` -> `_add_from_shelf` -> `_add_shelfmark_entry` with the page in the box). "Add to View" has no button: Browse's own picker fills the Browse inputs it reads, and with the Reading Desk open `browse_load` adds the pick to the desk (an Oxford Part's folio too, no longer sent to the Part view). Tests: `tests/test_shelf_picker_desktop_hosts.py`. Several at once (the desktop half of the web's #71): `on_several(service)`, when given, is what a click does instead of one pick, under the same visibility rule. Hosts: the Reading Desk (`GenizahGUI._browse_rd_pick_several`, from the desk toolbar's `btn_rd_shelf`; Browse reaches the same choice through its own picker's switch, above; purpose `reading_desk`; no desk and no manuscript open: no picker, "Please load a manuscript first"; `_browse_rd_take_from_shelf`: one on the desk is taken, what fits `_browse_rd_limit()` (30 manuscripts, 1,000 pages: `limit_for('reading_desk', desk_pages_function(searcher.page_count, _browse_rd_images_drawn), _browse_rd_base_ids)`: a manuscript at least as many pages as the images the desktop desk draws, the desk's manuscripts or the one shown) by `take`, the rest left chosen with the limit said, the pages read, and the image lists not held or not current fetched (`_browse_rd_images_known`, the test `_browse_rd_enrich_entry` makes: a stale Cambridge decision, a Katz or Oxford entry due a refresh), first under a progress window (`_browse_rd_preload`, `_browse_rd_full_manuscript`) before the desk changes, no desk: `_browse_enter_reading_desk` with the manuscript shown first; `_browse_rd_add_entries` adds them as one batch with one render; every desk source load goes through `_browse_rd_load_sources`, which keeps earlier workers connected until their results are in, and the desk's exit retires them, `_browse_rd_retire_sources`), the Fragment Puzzle (`desktop/puzzle.py::PuzzleCanvasWindow._add_several_from_shelf`, purpose `puzzle`, `_take_from_shelf`: what fits `_shelf_limit()` (30 fragments, `base_items`: on the canvas, loading, and sent from the shelf; two folios of one manuscript are two) sent through `_add_resolved_shelfmark`, answering `STAGED`; one already on the canvas is taken; each sent fragment leaves the kept choice only when its image is placed on the canvas it was sent to (`_shelf_landed`; a failed or broken image or a replaced canvas: `_shelf_failed`, it stays chosen); they are placed side by side as they land (`_shelf_cursor`); no new picker while they load, `SHELF_WAIT_S`) and the Lists tab (`GenizahGUI._lists_pick_from_shelf`, "Add from the shelf" `btn_lists_shelf`, not on the recent list; purpose `lists`; `_lists_take_from_shelf`: at most `LIST_SHELF_MAX` (2,000, the picker's limit too), one `add_items_bulk` of what the list does not hold, even as a page or image item; a save that did not reach lists.pkl takes nothing and a retry saves; a list in the trash takes nothing). Tests: `tests/test_shelf_picker_desktop_multi_hosts.py`. The Joins dialog's fragment B (DX15: a join holds any number of fragments): `btn_frag_b_shelf` -> `JoinsDialog._fragments_b_from_shelf` (purpose `join`, no store: kept while the picker is open) -> `_take_fragments_b`: the corpus picks in the order chosen, without fragment A or repeats; only A, or more than `JOIN_MAX` (30), is a warning that takes nothing (the picker stays open); one goes to `_set_fragment_b` as before, several to `_show_fragments_b` (the box shows "a; b", the records in `_picked_b`, which typing forgets and an Undo back to that text takes back; what is left of a list typed over, known by a shelfmark shown as several, is refused, while a typed catalogue form with a semicolon is resolved as before). Create Join then calls `_create_several_joins`: one `_create_one_join` (online and cached, or queued offline; the single path's `_finish_create_join` uses it too) from fragment A to each, with the same relationship and notes, a progress window and one summary; those not made stay in the box for the next Create. Tests: `tests/test_shelf_picker_desktop_joins_several.py`.

## desktop/widgets/flow_layout.py

`FlowLayout` / `FlowWidget`: a wrapping, right-to-left-aware layout with height-for-width; hidden widgets take no space. Used for the Search tab's second row (`search_row2`), the Composition title buttons (`comp_title_actions`), options row (`comp_options_row`) and letter-level options (`comp_passage_row`), and the viewer's info row (`info_flow`).

## desktop/widgets/filter_chip.py

`make_filter_chip(text, bg_color, on_click)`: a removable chip ("text  ×", dark-mode aware), clicking it removes that filter. Shared by the search's filter dialog (`dialogs_filter._make_chip`) and the Joins Lab's row of active filters (`JoinCandidatePane._refresh_filter_chips`, in a `FlowLayout` under the results toolbar: one chip per filter of the Filter dialog, "Clear all" from two on, and the count on the Filter button). The Joins Lab's Library and Domain choices are plain state (`facet_chosen` / `facet_mode`); its Filter dialog lists them as checklists (Domain the FJMS tree, `_fill_checklist`), each with Select All / Select None, counting live what the dialog's other choices keep (`_facet_rows`). Material and size are Manuscript features (`self._criteria`, the dialog's "Manuscript features…" button opens `CriteriaDialog(within=...)`; the anchor shortcuts fill them in), matched per manuscript by `CriteriaMatchWorker` (`_applied_criteria_ids`, `_criteria_ids_for`, answers kept in `_criteria_answers`), saved in the session (`_restored_criteria`). Tests: `tests/test_join_workbench_library_domain_qt.py`, `tests/test_join_workbench_criteria_qt.py`.

## shared/web_links.py

`web_browse_url(sys_id, page, volume_ie)`: the genizahsearch.com address of the page on screen, for the desktop's "Open on the website" / "Copy link" buttons (Manuscript Viewer `btn_rd_open_web` / `btn_rd_copy_web`; Browse tab `btn_b_open_web` / `btn_b_copy_web`, enabled by `_sync_browse_cite_button`). The website's own locator (`/browse?sys_id=&page=&volume_ie=`, as `web/pages/browse.py` builds it); `None` for a My Library (`97`) document, `sys_id` only for a synthetic metadata-only record. `page` resolves through the same `get_browse_page(p_num=...)` on both apps.

## web/joins_lab_link.py

The Joins Lab screen as a link (owner, 2026-10-19). The anchor stays in the readable `sys_id` /
`page` / `fl_id` / `volume_ie` parameters; the rest rides in one `state` parameter (compact JSON,
zlib-compressed, base64url, `v: 1`).

What `state` carries:
- `b`: the anchor-side builder;
- `g`: the global options;
- `o`: the other side;
- `vs`, `f`, `view`, and `gp` (the 0-based results page);
- `cmp`: the Compare pair, `[sys_id, page]`;
- `m`: the sender's marks, only on request, capped at 300.

Functions:
- `encode_share_state` / `decode_share_state`. Decode never raises. It caps the token at 12,000
  characters and the decompressed size at 200 KB, drops unknown keys, and coerces or drops every
  value. Builder rows go through `joins_lab_storage._cap_rows`.
- `clean_share_state`.
- `build_share_url`.
- `share_inputs_from_full_state`: the stored session in link shape, so one `_apply_inputs` serves
  both.
- `same_inputs`.

In `web/pages/joins_lab.py`:
- `_share_state` / `_share_url`;
- `_sync_address_bar`: `history.replaceState`, marks left out;
- `_copy_share_link`, through `web/clipboard.py`;
- `_apply_inputs`;
- `_restore_from_snapshot`;
- `_open_from_link`: reuses this tab's snapshot when the stored inputs equal the link's;
- `_own_marks`: what is persisted; a link's unchanged marks are not.

The route is `web/main.py::joins_lab_page_route(state=...)`. The Compare header's
`on_copy_link` lives in `web/components/compare_modal.py`.

## web/static/js/joins_lab_anchor_strip.js

The Joins Lab on a phone (2026-10-23). Under 1024px the anchor pane stacks above the work
column; once it has scrolled off, `anchor_strip` in `web/pages/joins_lab.py` (class
`joins-lab-anchor-strip`: thumbnail, shelfmark, a tap scrolls back up) shows under the header.
This script sets `is-visible` from an IntersectionObserver on the pane, copies the pane's image
into the thumbnail, and sets `under-hidden-header` while the header's reveal has hidden it; the
rules are in `web/static/common.css` ("Joins Lab anchor strip"). The Compare window's phone
layout is CSS over the `compare-pane-*` hooks in `web/components/compare_modal.py` ("Compare on
a phone"): the two images alone, each head one row, with the header's "Show text" button
toggling `compare-text-shown` on the panes row. Both are pinned in
`tests/test_phone_layout_rules.py`.

## shared/fragment_details.py

What the Joins Lab Compare window shows about a fragment besides its images, one rule for both apps:
- `info_line(library, domains, dating, width_cm, height_cm, material)`: library · domain(s) · date ·
  size · material, skipping what is unknown.
- `domain_labels(domains, hebrew=)`: Hebrew names in the Hebrew UI, English where a domain has none.
- `dims_text` and `ktiv_url`: `ktiv_url` is None for synthetic and My Library ids.
- `fetch_fragment_details(sys_id, page, meta_mgr=)`: library code and title (libraries.csv through
  `meta_mgr.csv_bank`), FJMS domains and copy date, and links in a fixed order: Ktiv, the library's
  viewer (NLI crossref `get_library_viewer_url`, else the Oxford part's `direct_link`), then PGP
  (`get_document_for_fragment`). It uses local reads only and never raises.

Consumers:
- Web: `web/components/compare_modal.py` `_render_pane_details`, fetched through the
  `details_fetcher` that `web/pages/joins_lab.py::_details_fetcher_sync` passes.
- Desktop: `desktop/join_workbench.py` `CompareDialog._render_pane_info`, with
  `_PaneDetailsWorker` off the UI thread.

## desktop/column_chooser.py

`ColumnChooser`: right-click a results header to show or hide columns; the choice is saved in the app config (`hidden_result_columns`, `hidden_comp_columns`). Every column shows until the user hides one (`default_hidden` exists but no caller uses it). `ColumnFitter` keeps every shown column inside the view's width (no sideways scrolling): the reading columns (Search: Snippet; Composition: Context + MS Context) take what the others leave, and when even their minimum does not fit the other columns shrink toward a floor. All columns stay Interactive -- not QHeaderView Stretch, whose neighbour drags resize the stretch column instead. A column widened by hand keeps its width; a reading column resized by hand pauses fitting until the header menu's "Fit columns to window". `CheckBoxHeader._on_resize_grip` (desktop/ui_widgets.py) lets a press on a resize grip reach Qt even on the checkbox and non-sortable columns, which could not be resized from their own edge before. Columns whose visibility the app derives from the data (Src, Witnesses) are not offered.

## Composition Search conditions (docs/plans/COMPOSITION_CONDITIONS_PLAN.md)

Extra texts under the Composition main text, each "must appear" / "must not appear" on the same image, an adjacent image (P+-1 in the same sys_id and IE) or the same manuscript; letter-level only.

- `shared/compound_query.py` (pure): `Condition` (strict `from_dict`; `version_names` -- one name per version, parallel to `versions`, owner 2026-10-15 for `QuotingTextsDialog`; `to_dict` omits the key when empty so an old saved condition and its fingerprint stay byte-identical, `from_dict` requires its length to match `versions` when present), `PageKey` / `parse_page_key` (corpus, LOCAL `..._F####`, V0.7 paths), `validate` (4 conditions, 10 versions, 25 searches, 10,000 letters, the length floor), `search_scope`, `VersionSearch` / `cut_reason`, `judge` (the table in the module docstring; dropped > removed > unresolved > main), `PageOutcome` (strict restore), `route` (caps Main and Filtered AFTER judging, never Removed / Not fully checked), `fingerprint`. "Own text" (owner, 2026-10-14, section 12): `OWN_TEXT_MIN` (40) / `EDGE_ALLOWANCE` (12), `own_text_runs` (record id -> longest contiguous uncovered run from {record: windows} maps, never summing islands), `must_not_version_search` (one must_not version's `ConditionSearch` plus its protection search(es), plus `seed_windows` -> the `VersionSearch` to judge; protection is the UNION of `seed_windows` and the protection searches' own `hit_windows`; ANY protection cut removes nothing), `protection_scopes` (one `(pages, sys_ids)` per DISTINCT must_not `where`, shared scope planning for the worker and the gate), `seed_protection_windows` ({record: windows} from `page_windows` on main-text result rows).
- `shared/passage_pages.py`: `PageIndex` -- (sys_id, IE, P) -> record and sys_id -> records, built once per index build (`build_identity`: manifest plus the record table, because reordered builds can share a manifest) and cached; `mask_for` refuses another build.
- `shared/passage_search.py::search_passage(record_mask=)`: exhaustive over a mask -- every gram admitted, postings filtered before clustering. `PassageHit.windows`: the accepted windows' page-side MATCHED-CORE (r0, r1) bounds UNMERGED -- `(min_r, max_r + K)`, BEFORE the verify-margin extension -- alongside the (coarser, merged, margin-extended) `spans`; own_text_runs needs letters actually matched, not the margin-padded kind.
- `shared/passage_parallels.py::PassageSearcher.search_condition` (`CONDITION_VERIFY_CAP` 500,000, `CONDITION_CANDIDATE_CAP` 2,000,000; mask built from keys inside the call; verified hits unrendered, optional `render_limit` rows; reports a stop) -> `ConditionSearch` (now also `hit_windows`: record id -> `PassageHit.windows`, for the own-text rule). `search_composition_logic`'s own rows (not `search_condition`'s) also carry `page_windows` (= `hit.windows`), for the own-text rule's protection union.
- `desktop/passage_lifecycle.py::run_install_and_swap(root, download_dir, release_live_state, cancel_check, slot)` (2026-12-07): a downloaded letter-level index put in place like a build -- the lock, the download folder renamed to staging, proven to open, then `_release_and_swap` (the swap's second half, shared with `run_build_and_swap`; `restore_to` hands a download refused by readers back for a retry, where a build's staging is dropped as before). Tests: `tests/test_passage_install_download.py`
- `desktop/passage_lifecycle.py`: `PassageSearchAdapter.search_condition` and `_call_in_lease` (the one lease + exception boundary); `excluded_page_counts()` (unsearchable pages per manuscript, from `excluded_records.tsv`). Also used, unchanged, to search PROTECTION (the main text as typed, over a must_not condition's scope) for the own-text rule.
- `desktop/gui_threads.py::CompoundCompositionThread`: every main-text witness, then ONE protection search per distinct scope among the must_not conditions (`cq.protection_scopes`; own progress step, same Stop/generation handling as a condition version), then every condition version -- a must_not version's `VersionSearch` comes from `cq.must_not_version_search` (protection = that search's windows UNION the main search's own `page_windows`, via `cq.seed_protection_windows`), a must version's from `.as_version_search()` unchanged; Stop inside steps; generation checked after every step; evidence rows tagged per condition, but for a must_not condition only for its DECISIVE records (`VersionSearch.hit_record_ids`) -- a kept page never shows a non-decisive quoting match as evidence.
- `desktop/compound_ui.py`: `ConditionsStrip` (under the main text; no "Add" button -- hidden when there are no conditions; `add_condition(requirement)`, `can_add`, `add_disabled_reason`, `open_quoting_texts()` -- owner 2026-10-15, the "Quoting texts..." menu item's own entry point: edits the first existing must_not condition if there is one, else adds one), `_dialog_for` (dispatches `ConditionDialog` for `REQ_MUST`, `QuotingTextsDialog` for `REQ_MUST_NOT` -- a LAZY import, so this module stays free of `desktop/quoting_texts_dialog.py`'s network code; used by both `add_condition` and `_edit`, so a row's edit button always opens the dialog matching ITS OWN requirement, never a fixed one), `ConditionDialog` (requirement FIXED at construction -- `requirement=` or the edited `condition`'s own; no requirement combo; must_not defaults to `WHERE_SAME_IMAGE` since 2026-10-14's own-text rule; still constructible with `REQ_MUST_NOT` for old callers and `scripts/verify_compound_conditions.py`, but nothing in the UI routes to it any more), `condition_summary`.
- `desktop/quoting_texts_dialog.py` (owner, 2026-10-15): `QuotingTextsDialog` -- the "Quoting texts..." dialog, built to LOOK LIKE `desktop/filter_text_dialog.py::FilterTextDialog` rather than the generic `ConditionDialog`: a list of named texts (Sefaria ref, custom name or file name; no on/off checkboxes -- one search, not several filter sources), "Load from Sefaria..." (reuses `AllSourcesDialog` to pick a book, then `PassagePromptDialog` for the passage within it -- an empty or whole-book answer is refused before any fetch, since Sefaria returns the whole book otherwise), "Add Custom Text" / "Load from files..." (reused unchanged), one place for every text. `condition()` returns one `Condition(REQ_MUST_NOT, ..., version_names=...)`. The fetch thread (`SefariaFetchThread`, reused) is cancelled and waited for on `accept`/`reject`/`closeEvent` alike, so it never outlives the dialog.
- `genizah_app.py`: one "Filter texts" button/menu on the Composition tab (owner, 2026-10-14, replacing the old "Filter Text" button and the strip's own "+ Add condition"): `_build_comp_filter_menu` (three items -- "Quoted texts..." opens `open_filter_dialog` unchanged; "Quoting texts..." calls `ConditionsStrip.open_quoting_texts()` since 2026-10-15; "Add condition..." calls `_comp_add_condition(REQ_MUST)`), `_refresh_comp_filter_menu` (on `aboutToShow`: item 1's active-source count, items 2/3 enabled state and tooltip from `ConditionsStrip.add_disabled_reason`). `_comp_compound_gate` (after the dispatch-time demotion; refuses any other method), `_attach_compound_evidence`, `_add_compound_groups` ("Removed by a condition", "Not fully checked"), `_compound_viewer_fields` / `_compound_page_note` (the viewer's per-image highlights and evidence strip; `ResultDialog._pattern_for_current_page`, `_refresh_compound_strip`), `_compound_export_buckets` / `_split_by_compound_category` (exports file rows by stored outcome), `_restore_comp_conditions`, `_snapshot_has_compound_rows` (judged rows are never restored).
- Gates: `tests/test_compound_query.py`, `test_compound_worker.py`, `test_compound_persistence.py`, `test_compound_ui_gui.py` / `test_quoting_texts_dialog_gui.py` (GUI lane), compound cases in `test_comp_flat_markers_and_xlsx_columns.py`; real index: `scripts/verify_compound_conditions.py [--self-test] [--cases FILE]` (own-text control case: the main text given as its own must_not condition removes nothing).

## desktop/passage_witnesses.py

The desktop's multi-witness state machine -- identity, duplication, staleness, capacity, fusion and persistence. Qt-free by construction, so every rule is reachable from a test without a QApplication.

`fuse_and_cap` applies the 200-group cap ONCE to the fused list, ordered by `fusion_score`; each witness is searched uncapped (`get_passage_searcher(..., render_cap=0)`) because capping per witness first fuses already-truncated lists. `fusion_set` builds the set for one fusion from a roster plus row caches, so a later auto-expand round searches only what it just promoted -- `1 + rounds x K` searches rather than quadratic. The cap is a flat 25 at every depth, unlike the web's 25/8/4, because a desktop shares no pool and no timeout.

The worker that drives it is `gui_threads.MultiWitnessCompositionThread`, which loops rather than using the engine's own `witnesses=[...]` fan-out so that Stop has a checkpoint between witnesses. `manuscript_ids` tells it which witnesses are manuscripts: their transcriptions are searched with `mark_cues=False`, never parsed for marked words.

## shared/passage_fusion.py

Rank fusion for multi-witness passage search. Pure -- no engine, no NiceGUI,
no I/O -- because it has two callers with different shapes that must not
drift: `POST /api/parallels` fans N witnesses out inside ONE request and
fuses at the end, while `web/pages/parallels.py` is a session that searches
each newly added witness alone and re-fuses against what is already on
screen. Same maths, one definition. The measurements behind it (and why
concatenation starves here but not on the chunk engine) are in
docs/specs/passage-matching-algorithm.md SS10.2b.

- **Function** `witness_id_for` — canonical short id for the Nth witness
- **Function** `text_digest` — stable short digest of a witness text, for the search fingerprint
- **Function** `split_pasted` — split a bulk paste on blank lines; returns `(texts, skipped_too_short)`, never a silent drop
- **Function** `tag_rows` — stamp `witness_id` / `witness_label` / `witness_rank`; THE one place a rank is assigned
- **Function** `fuse` — one row per record, RRF-scored (k=60); the winning witness supplies every rendered field; `contributor_page_windows` keeps every contributor's windows (read by `shared/passage_stages.py`); `cue_hits` merges every contributor's marked words found (`shared/passage_cues.py::merge_cue_hits`)
- **Function** `_contributor_windows` — union of the contributors' page windows; None when none carries any
- **Function** `fuse_witness_buckets` — one `(witness_id, main, filtered)` triple per witness in, one `main, filtered` pair out: one witness passes through untouched, several are routed and fused (`rank_and_route` + `fuse_routed`); used for the second search of a staged length on both apps
- **Function** `split_ids` — parse a fused row's flat `witness_ids` scalar
- **Function** `group_stats` — per-manuscript `{witness_count, fusion_score, witness_ids}`; the count is a UNION across the group's rows, never a sum
- **Function** `sort_key_for` — group ordering under a user-chosen sort

## shared/passage_parallels.py

- **Function** `_derive_uid` (Line 145)
- **Function** `_extract_sys_id` (Line 150)
- **Class** `_RegexSysIdParser` (Line 155) — Minimal `UidComponentParser` (shared/parallels_service.py's Protocol)
    - Method `parse_full_id_components` (Line 166)
- **Function** `_highlight_span` (Line 170) — Build a `*match*`-marked snippet around normalized-stream span
- **Class** `PageTextFetcher` (Line 202) — Structural type for the injected text source (SEED-016 #3 style).
    - Method `get_full_text_by_header` (Line 214)
- **Class** `PassageSearcher` (Line 219) — A `CompositionSearcher` (shared/parallels_service.py) backed by the
    - Method `__post_init__` (Line 235)
    - Method `search_composition_logic` (Line 241) — Same parameter names/order as
      (`mark_cues=True`: each typed witness's marked words are taken out before the search, and every rendered row gets `cue_hits` / `cue_pattern`; see `shared/passage_cues.py`)
      (`filter_text`: Quoted texts; a record with no own text outside the quoted stretches goes to `filtered` with `filter_reason='source_text'`, `shared/passage_quoted.py`)
    - Method `_render_highlights` (Line 378) — Fill in `text` / `source_ctx` / `chunk_hits` for ONE row (either a

## web/passage_assets.py

- **Class** `_PassageState` (Line 71)
- **Function** `load_passage_state` (Line 80) — Open + validate the passage index ONCE at startup.
- **Function** `passage_available` (Line 116) — The ONE predicate any future passage-matching surface must gate on.
- **Function** `passage_multi_witness_available` — The ONE predicate for multi-witness passage search (its own flag ANDed with `passage_available()`).
- **Function** `get_passage_searcher` (Line 127) — A fresh ``PassageSearcher``, or ``None`` when unavailable.

# Discovery and passage-matching core modules (generated 2026-09-18)

Generated with `python scripts/gen_code_index_section.py` for the thirteen `shared/discovery_*.py`
modules and the four passage core modules (`passage_index`, `passage_search`, `passage_normalize`,
`passage_policy`) that had no section. Their roles are described in
[docs/architecture/OVERVIEW.md](architecture/OVERVIEW.md).

## shared/discovery_band_labels.py

- **Function** `_canon_band_key` (Line 73) — Normalize a stored `confidence_band` key to its v2 canonical form.
- **Function** `band_label` (Line 123) — The EN or HE display label for a stored (evidence_source,
- **Function** `review_overlay` (Line 155) — The review-status marker for a claim. Returns the
- **Function** `format_precision_copy` (Line 194) — Render a `band_precision` row's precision as user-facing copy, per
- **Function** `band_measurement_status` (Line 232) — A machine-readable status enum derived data-driven from a
- **Function** `is_default_eligible` (Line 272) — Whether a claim shows on the DEFAULT (non-expanded, non-toggled)
- **Function** `serialize_banded_claim` (Line 324) — Compose the ONE band-bearing presentation object every discovery

## shared/discovery_display_strings.py

- **Function** `_lang_key` (Line 103)
- **Function** `_pick` (Line 107)
- **Function** `relation_chip` (Line 174) — The reader-facing chip for a rendered relation -- "Matches this work" /
- **Function** `relation_tooltip` (Line 192) — The frozen band label, UNMODIFIED, for use as the relation chip's
- **Function** `_coverage_percent` (Line 258) — Parts-per-million -> a whole percent, clamped to [0, 100]. `None`
- **Function** `row_headline` (Line 272) — The match-framing headline for one row.
- **Function** `coverage_label` (Line 330) — The standalone name of the one permitted figure, for a tooltip, an
- **Function** `low_coverage_note` (Line 344) — The optional note under a row whose match covers little of the page.
- **Function** `granularity_subline` (Line 358) — The optional sub-line under a row whose identical-span group
- **Function** `locus_subline` (Line 368) — The baked scholarly address, with one language-neutral structural cue.
- **Function** `missing_title` (Line 392) — What a row shows when the work's title could not be resolved. Four of
- **Function** `not_an_identification_note` (Line 406) — The italic qualifier the middle disclosure bucket carries. D-13e
- **Function** `section_header` (Line 451) — One of the four panel/work-page section headers, in match framing.
- **Function** `this_page_marker` (Line 473) — The reader-aid marker on a manuscript-pane work chip whose pages
- **Function** `disclosure_toggle` (Line 547) — The label of one disclosure toggle.
- **Function** `divergence_warning` (Line 565) — The warning ruling F requires beside a divergence control. It records
- **Function** `divergence_chip` (Line 603) — The neutral marker one catalogue-divergent row carries.
- **Function** `related_pages_label` (Line 635) — The bare label for the related-pages count.
- **Function** `related_pages_count_line` (Line 640) — The related-pages count line, with singular agreement in both
- **Function** `bucket_name` (Line 656) — The bilingual bucket name, straight from
- **Function** `rule_sentence` (Line 666) — The ONE reader-facing sentence describing the two-bucket rule,
- **Function** `recall_disclaimer` (Line 673) — The D-12 recall disclaimer, straight from
- **Function** `novelty_strings` (Line 730) — The four candidacy strings, keyed `toggle` / `badge` / `subline` /
- **Function** `novelty_unknown_badge` (Line 745) — The muted counterpart of the candidacy badge, for a row whose
- **Function** `filter_codes` (Line 775) — Every relation filter code, in display order.
- **Function** `filter_code` (Line 780) — The short code for a stored relation kind. Raises on an unknown kind
- **Function** `is_filter_code` (Line 793) — Whether `code` is one of the three relation filter codes. A stored
- **Function** `filter_label` (Line 800) — The reverse direction: a short code -> the label a reader sees for
- **Function** `matches_filter_codes` (Line 813) — Whether a row of `relation_kind` survives a relation filter holding
- **Function** `excerpt_strings` (Line 881) — Every excerpt-disclosure string, resolved for one language.
- **Function** `service_state_message` (Line 920) — The reader-facing message for one envelope status. `ok` returns an
- **Function** `retry_label` (Line 936) — The retry affordance that accompanies every non-ok service state.
- **Function** `display_work_title` (Line 972) — The title a READER sees for a work, applying any owner-ruled curated

## shared/discovery_errors.py

- **Class** `DiscoveryUnavailable` (Line 16) — Raised when a ``DiscoveryService`` read cannot complete right now:
- **Class** `DiscoveryOverload` (Line 24) — Raised specifically when the bounded heavy-query concurrency

## shared/discovery_family.py

- **Function** `base_family` (Line 60) — The A0c-frozen four-way: ja / bible / canonical / other_staged.
- **Function** `assign_family` (Line 72) — The fam-v1 five-way: the base rule, then the pinned daf overrides.

## shared/discovery_grouping.py

- **Function** `collapse_canonical` (Line 50) — Collapse `rows` that share the same `canonical_work_id` into ONE
- **Function** `lead_attribution` (Line 91) — Deterministic lead attribution for an identical-span group -- several
- **Function** `normalize_title` (Line 147) — NFC + strip quote/geresh/gershayim marks + collapse whitespace.
- **Function** `titles_share_prefix` (Line 163) — True when the two (already-normalized) titles share a >= min_len
- **Function** `works_related_by_title` (Line 176) — D-13d's ratified separation predicate (136-GATE1-DECISIONS.md § A
- **Function** `separate_granularity` (Line 219) — For an identical-span group (>=2 works claiming a byte-identical

## shared/discovery_locus.py

- **Class** `LocusAddress` (Line 64) — One parsed address. `sub` is the verse / mishnah / halakhah, if the address has one.
- **Function** `norm_stream` (Line 78) — The reference corpus's coordinate system: (letter stream, offset map).
- **Function** `stream_offset_for_raw` (Line 105) — Raw (NFC) character position -> offset in the normalized letter stream.
- **Function** `heb_numeral` (Line 139) — 1 -> 'א', 15 -> 'טו', 176 -> 'קעו'. For addresses that arrive as integers.
- **Function** `parse_unit_numeral` (Line 157) — 'קעו' -> 176, and '176' -> 176. None when the label is not a numeral.
- **Function** `amud_ordinal` (Line 208) — 'א' -> 1 ... 'ד' -> 4; 0 when the label names no column.
- **Function** `sefaria_daf` (Line 222) — Sefaria's flat Talmud section index -> (daf, amud), amud 1 = ע"א.
- **Function** `daf_label_he` (Line 246) — (14, 1) -> 'יד ע"א'. `prefix` names a foliation that is not the tractate's.
- **Function** `units_for_span` (Line 310) — Half-open stream interval ``[start, end)`` -> inclusive ``(lo_ord, hi_ord)``.
- **Function** `_floor_index` (Line 364) — Index of the last unit starting at or before `offset` (0 when it precedes all).
- **Function** `split_at_citation_breaks` (Line 376) — Split one unit range wherever the CITATION stops running forwards.
- **Function** `compress_pieces` (Line 415) — Merge unit intervals into display runs -- BY CITATION ADJACENCY ONLY.
- **Function** `citation_seq_for_daf` (Line 462) — [(daf, amud)] -> the dense citation positions `compress_pieces` wants.
- **Function** `citation_runs` (Line 482) — Unit-ordinal ranges -> the runs of CITATION POSITIONS they witness.
- **Function** `_label_at` (Line 525) — Look a label up by ordinal or by citation position, refusing a miss.
- **Function** `label_segments` (Line 540) — Split a compound label on `, ` -- but NEVER inside brackets.
- **Function** `_label_word_key` (Line 626) — A citation word folded for comparison against a title word.
- **Function** `strip_work_title_prefix` (Line 633) — `labels` with the work's own title removed from the head of each one.
- **Function** `shorten_range_tail` (Line 750) — The tail of a range, with whatever it already shares with the head removed.
- **Function** `render_ranges` (Line 797) — Runs -> the displayed citation, e.g. ``ב–יא; טו–לב``.
- **Function** `render_locus_label` (Line 820) — Render witnessed work-side spans in one work's citation system.
- **Class** `RefSpanProjectionError` (Line 870) — Fail-closed error reading a match row's paired page/work spans.
- **Class** `RefAlignment` (Line 874) — ONE dual-side alignment, exactly as the producer paired it.
- **Function** `parse_ref_span_alignments` (Line 888) — EVERY dual-side alignment a match row carries, in the producer's own order.
- **Function** `select_primary_alignment` (Line 936) — The ONE alignment a single evidence row carries. This rule is FROZEN.
- **Function** `merge_witnessed_spans` (Line 958) — Half-open work-side spans -> the same witnessed text, without repetition.
- **Function** `select_locus_work` (Line 1000) — Pick the ONE coordinate space an identification's address is rendered in.

## shared/discovery_main_pool.py

- **Function** `_field` (Line 126) — Read `name` off `obj`, which may be a plain Mapping (dict) OR the
- **Class** `Identification` (Line 137) — One hand-built (manuscript x canonical work) identification record.
- **Function** `main_pool_decision` (Line 186) — Decide whether `identification` belongs in the main pool.
- **Function** `main_pool_sentence` (Line 289) — The ONE reader-facing sentence describing the two-bucket rule, in EN
- **Function** `bucket_label` (Line 317) — The bilingual display name of the bucket `in_main_pool` selects --

## shared/discovery_novelty.py

- **Function** `is_candidate_for_new_finds` (Line 231) — The public "Candidates for new finds" predicate (decision E). Raises
- **Function** `is_hidden_by_default` (Line 241) — Ruling F's divergence-shade predicate: True only for
- **Function** `divergence_correctness_applicable` (Line 260) — True only for diverges_work/diverges_part -- callers (the build
- **Function** `novelty_columns_for` (Line 269) — The pure verdict -> column mapping plan 136-12's build script calls,
- **Function** `provenance_label` (Line 359) — names the source where it is nameable ("recorded in the
- **Function** `load_alias_groups` (Line 391) — Loads the curated work-id alias-group artifact (a JSON object shaped
- **Function** `novelty_work_key` (Line 414) — The reviewed, alias-aware identity a novelty check keys on.
- **Function** `normalize_free_text` (Line 461) — NFC-normalize, strip nikud (``shared.text_normalize.strip_nikud_joining_words``, the function named ``strip_nikud`` when INPUT_NORMALIZATION_SPEC was pinned)
- **Class** `BatchResponseInvalid` (Line 585) — A batched response could not be safely aligned to the cases sent.
- **Function** `resolve_batch_model_output` (Line 597) — Maps a raw BATCHED response to per-case stored columns, keyed by the
- **Function** `build_cache_key` (Line 670) — Builds the novelty LLM gate's cache key deterministically over
- **Function** `resolve_model_output` (Line 684) — Maps a raw structured model response to the stored

## shared/discovery_panel_model.py

- **Class** `ArbitrationOutcome` (Line 270) — What one (claims status, page-scope state) combination decides.
- **Class** `PanelContractError` (Line 338) — A refusal this module composed ITSELF, and whose text is therefore safe
- **Function** `_reduce_to_type` (Line 378) — Re-raise material for an exception this module did not compose.
- **Function** `_int_or_refuse` (Line 387) — `int(value)`, with the conversion's own error message suppressed.
- **Function** `_validate_envelope` (Line 408) — Reject anything that is not a four-key envelope.
- **Class** `PanelServiceBundle` (Line 453) — The model's ONLY input: the five live envelopes, verbatim.
    - Method `__post_init__` (Line 469)
    - Method `with_related_rows` (Line 484) — A copy carrying the lazily-fetched related-page rows -- what a
- **Function** `_is_ok` (Line 495)
- **Function** `_envelope_total` (Line 499) — The envelope's own total. `total` is artifact content, so the
- **Function** `_is_ok_zero` (Line 506) — A SUCCESSFUL zero -- the only state the entry control hides on.
- **Function** `_items` (Line 511)
- **Function** `_service_state` (Line 515) — The temporary-unavailable copy plus its retry, for a section whose own
- **Function** `_scope_state` (Line 531) — Which of the four page-scope states the bundle describes.
- **Function** `_routed_title` (Line 558) — `(display title, title_missing)` for one row.
- **Function** `_display_work_id` (Line 573)
- **Function** `_band_rank` (Line 577) — The row's band rank, with an out-of-lattice/absent rank sorting LAST.
- **Function** `_split_confirmed` (Line 588) — `(confirmed, rest)`, order preserved.
- **Function** `_in_ratified_order` (Line 602) — `members` in `lead_attribution`'s total order -- the ratified order, over
- **Function** `_collapse_duplicates` (Line 614) — `grouping.collapse_canonical`, applied only to rows that HAVE a canonical
- **Function** `_span_key` (Line 652)
- **Function** `_group_by_span` (Line 659) — Split `rows` into standalone rows and identical-span groups (>=2 rows on
- **Function** `_generic_group` (Line 677) — One identical-span group of genuinely different works, as it leaves the
- **Function** `_is_shipped` (Line 717) — D-13g limb 1, read from the row's OWN routing status.
- **Function** `_is_human_confirmed` (Line 722) — D-13g limb 2, and ONLY the explicit adjudication limb.
- **Function** `_is_default_surface_eligible` (Line 740) — D-13g's eligibility predicate, EXACTLY: `routing_status == 'shipped'`
- **Function** `_validate_claim_row` (Line 803) — The D-13g contract on ONE input claim, checked at the model boundary.
- **Function** `_is_catalogue_divergent` (Line 889) — Whether this claim contradicts a catalogue identification (ruling F).
- **Function** `_disclosure_level_for` (Line 920) — Which disclosure level one identification row belongs to.
- **Function** `_anchor_identity` (Line 977) — The four anchor-identity fields the work expansion needs, ALL-OR-NONE.
- **Function** `_expansion_descriptor` (Line 1021) — The "other manuscripts matching this work" expansion, as a DESCRIPTOR the
- **Function** `_nested_entry` (Line 1036)
- **Function** `_identification_row` (Line 1046) — One emitted identification row.
- **Function** `_compose_rows` (Line 1154) — The pipeline, in the ONE order that is correct.
- **Function** `_sort_offset` (Line 1249) — One passage offset as a sort key: `(present, magnitude)`.
- **Function** `_lead_sort_key` (Line 1263) — Deterministic emission order: strongest band first, then the passage's
- **Function** `related_page_row` (Line 1286) — ONE related-page row as the panel may render it -- and the composite
- **Function** `_related_pages` (Line 1325)
- **Function** `_work_chip` (Line 1387)
- **Function** `_work_chip_sort_key` (Line 1423) — Strongest band first, then the widest page span, then the work id -- a
- **Function** `_on_this_page_work_ids` (Line 1433) — The work ids claimed on the CURRENT page, for the manuscript pane's
- **Function** `_manuscript_pane` (Line 1449)
- **Function** `_manuscript_reports_identifications` (Line 1515) — Whether the WHOLE-MANUSCRIPT read is evidence of anything at all.
- **Function** `_entry_control` (Line 1536) — Visibility is a FIELD on the model, not a render-time expression.
- **Class** `PanelModel` (Line 1596) — Everything the renderer needs, and no judgement left for it to make.
    - Property `related_pages` (Line 1618)
    - Property `generic_groups` (Line 1624)
    - Method `_level` (Line 1627)
    - Method `as_dict` (Line 1633) — The whole emitted model as plain data -- what the honesty sweep
- **Function** `iter_rows` (Line 1639) — Every emitted identification row, in disclosure-level order.
- **Function** `build_panel_rows` (Line 1646) — The panel's whole display model, as a pure function of the envelope set.
- **Function** `_build_panel_rows` (Line 1667)

## shared/discovery_relation_matrix.py

- **Class** `RelationMatrixError` (Line 87) — A parameterization or stored-value problem that must stop a build.
- **Class** `MatrixParameterization` (Line 92) — The two open parameters of §2, and only those.
    - Method `__post_init__` (Line 105)
- **Class** `RelationInputs` (Line 130) — One identification's matrix inputs, all six of them.
- **Function** `render_relation` (Line 159) — Return the rendered relation for one identification.
- **Function** `cap_member_relation` (Line 231) — §3.2: what ONE member-grain row may assert, given its identification's
- **Function** `relation_rank_sql` (Line 302) — A SQL expression ranking ``column``'s rendered relation, strongest = 0.
- **Function** `relation_from_rank` (Line 327) — The inverse of :func:`relation_rank_sql`. Anything that is not an exact
- **Function** `work_divergence_ratios` (Line 345) — Step 4a's per-work divergence ratios, from ``(canonical_work_id,
- **Class** `RegionInputUnavailable` (Line 396) — Raised when step 3 is ACTIVE but no region source is present.
- **Function** `iter_relation_inputs` (Line 413) — Yield ``(identification_id, RelationInputs)`` for every row of a
- **Function** `region_bands_by_work` (Line 497) — This asset's region bands, grouped by ``work_id`` and sorted.
- **Function** `covering_verdict` (Line 539) — The verdict of the band CONTAINING ``[w_start, w_end)``, or ``None``.
- **Function** `footprint_verdicts` (Line 577) — ``identification_id -> footprint_all_non_discriminative``, the tri-state.
- **Function** `curated_quoter_work_ids` (Line 614) — The canonical work ids on this asset's curated quoter list.
- **Function** `recompute_and_store` (Line 634) — Recompute ``rendered_relation`` for every identification and store it.
- **Function** `stored_relation_mismatches` (Line 658) — Row-for-row recompute-equality: return
- **Function** `parameterization_meta_rows` (Line 682) — The ``(key, value)`` meta rows recording which parameterization an
- **Function** `parameterization_from_meta` (Line 701) — Reconstruct the parameterization an asset was built under.

## shared/discovery_service.py

- **Function** `_get_float_env` (Line 309)
- **Function** `_get_int_env` (Line 319)
- **Function** `_get_positive_int_env` (Line 329) — Like ``_get_int_env``, but coerces to >= 1 (M3) -- a non-positive or
- **Function** `_get_positive_float_env` (Line 339) — Like ``_get_float_env``, but coerces to > 0 (M3) -- a non-positive
- **Function** `_shutdown_executors` (Line 348) — Retire a collected service's per-budget threadpools.
- **Function** `_parse_json_field` (Line 364) — Best-effort JSON parse for the seed_spans/seed_ms_ids TEXT columns.
- **Function** `_band_rank` (Line 408) — Lower is "stronger" (rank 0 = expert_verified, the strongest band).
- **Function** `_page_number_from_page_id` (Line 417) — The folio number carried INSIDE a page id, or None.
- **Function** `_volume_ie_from_page_id` (Line 443) — The inventory-entry (volume) id carried INSIDE a page id, or None.
- **Function** `_browse_address_from_page_id` (Line 465) — `(folio, volume)` for a page id -- BOTH or NEITHER, never one of the two.
- **Function** `_representative_browse_address` (Line 488) — The expansion row's two `/browse` address keys, as a dict to splat.
- **Function** `_build_band_rank_case_sql` (Line 593) — Build the frozen band-rank lattice as a SQL CASE expression (H1) --
- **Function** `eligibility_clause` (Line 680) — The `AND`-prefixed routing predicate for `mode`, or `''` for `all`.
- **Function** `_review_toggle_mode` (Line 703) — `include_review` as an eligibility mode -- the one place the toggle's
- **Function** `findings_novelty_offered` (Line 763) — Whether a row of `unit` can DISPLAY a single novelty verdict.
- **Function** `novelty_view_shades` (Line 885) — The `novelty` argument for a selector view. THE authority on that mapping.
- **Function** `findings_divergence_offered` (Line 899) — Whether the divergence axis can change ANYTHING, given the candidacy
- **Function** `_validate_contribution_shades` (Line 1138) — Raise unless every contribution shade is in the novelty vocabulary.
- **Function** `_build_launch_contribution_sql` (Line 1163) — The ONE grouped statement both contribution figures are computed with.
- **Function** `_build_launch_manuscript_sql` (Line 1188) — Distinct CONTRIBUTING manuscripts, on the same basis as the total above.
- **Function** `_like_prefix` (Line 1209) — `value` as a LIKE pattern matching its own children (`value / ...`),
- **Function** `_build_findings_filter` (Line 1232) — The ONE findings predicate, shared by the row query and the facet
- **Function** `_divergence_flag_sql` (Line 1507) — `(expression, params)` for a findings row's own divergence flag.
- **Function** `_build_findings_query` (Line 1527) — Build the findings query for ONE unit. The single query builder -- all
- **Function** `_build_manuscript_works_sql` (Line 1607) — The D-13h manuscript-scope query, as SQL, for `n_page_ids` bound
- **Function** `_build_work_witnesses_ranked_cte_sql` (Line 1679) — The ranked CTE body. `restrict_work_id=False` builds the CORPUS-WIDE
- **Function** `_validate_anchor_identity` (Line 1783) — Enforce the all-or-none invariant; return True when the anchor is
- **Function** `_resolve_displayed_band` (Line 1808) — DATA-01: the WEAKER of the two claims' bands -- `(evidence_source,
- **Function** `_build_work_expansion_pipeline` (Line 1856) — Build the shared `WITH ranked ... unit_best ... filtered` prefix and its
- **Function** `build_work_expansion_rows_sql` (Line 1943) — The paginated expansion row query. Built from the shared pipeline, so it
- **Function** `build_work_expansion_count_sql` (Line 1958) — The EXACT count of distinct witness UNITS the row query would return
- **Function** `_project_work_witnesses` (Line 1977) — Group ``claim_rows`` (one row per real (page_id, work_id) witness
- **Function** `_present_expansion_row` (Line 2162) — One raw expansion query row -> the INTERNAL expansion row.
- **Function** `_export_page_guard` (Line 2249) — How many pages an export walk may fetch before it is treated as runaway.
- **Class** `DiscoveryService` (Line 2262) — The one async read-only chokepoint over ``discovery.db``.
    - Method `__init__` (Line 2271)
    - Method `_get_conn` (Line 2368)
    - Method `is_available` (Line 2425)
    - Method `_has_locus_display` (Line 2434) — Whether this exact asset advertises the additive baked-label contract.
    - Method `_has_locus_filter` (Line 2450) — Whether this asset carries the interval index used by range filters.
    - Method `_clamp_page` (Line 2471)
    - Method `_clamp_page_size` (Line 2479)
    - Method `get_version` (Line 2508)
    - Method `excerpts_available` (Line 2522) — PLAN-textvtext-excerpts.md: True iff the LOADED sidecar carries
    - Method `get_band_precision` (Line 2573) — BAND-02: the matching ``scope='band'`` ``band_precision`` row, or
    - Method `get_band_precision_collection` (Line 2604) — The ``scope='collection'`` ``band_precision`` row -- the
    - Method `get_band_claim_counts` (Line 2634) — Codex #9/#B1: the version-aware, SHIPPED, DISPLAY-DEDUPLICATED
    - Method `get_claims_for_page` (Line 2668) — PANEL-01/02: the manuscript's banded claims on this page, each at
    - Method `_query_claims_for_page` (Line 2699) — The single page query: claim + display evidence + the materialized
    - Method `_band_measurements` (Line 2817) — `(evidence_source, confidence_band) -> (measurement_status, ci_low)`
    - Method `_present_claim_row` (Line 2857) — One raw query row -> the surface-safe panel row.
    - Method `get_claims_for_page_enveloped` (Line 2911) — The SYNC enveloped shape of `get_claims_for_page` (D-13).
    - Method `get_manuscript_works_enveloped` (Line 2947) — "Elsewhere in this manuscript", as NAMED works (D-13h).
    - Method `get_related_page_count_enveloped` (Line 3019) — The header figure: DISTINCT opposite pages for this anchor,
    - Method `get_related_pages_enveloped` (Line 3058) — The rows behind the toggle: ONE row per DISTINCT opposite page,
    - Method `_clamp_findings_page_size` (Line 3170)
    - Method `_first_match_pages` (Line 3179) — `{(sys_id, canonical_work_id): first matched page id}`, in ONE query.
    - Method `get_locus_units_enveloped` (Line 3221) — Ordered address units for one selected work, when the asset supports it.
    - Method `get_findings_enveloped` (Line 3255) — The corpus-wide findings query, in whichever of the three offered
    - Method `_export_artifact_identity` (Line 3449) — `(resolved path, sidecar_version)` -- the identity the export pins
    - Method `_export_timeout` (Line 3468)
    - Method `_export_walk` (Line 3472) — Every page of ONE `get_findings_enveloped` query, as a flat list.
    - Method `collect_findings_for_export` (Line 3550) — EVERY row matching the filters, plus its excerpt, in ONE envelope.
    - Method `get_findings_facets_enveloped` (Line 3809) — The domain / author / work cascade, mirroring the catalogue page's
    - Method `_project_facets` (Line 3919) — Shape the grouped rows into facet rows.
    - Method `_findings_timeout` (Line 3973)
    - Method `_query_launch_contribution` (Line 3981) — `(rows_by_shade, total, manuscript_count)` on ONE basis.
    - Method `_copy_launch_envelope` (Line 4000) — A DEFENSIVE COPY of a cached launch envelope.
    - Method `get_launch_stats_enveloped` (Line 4016) — Ruling U's launch statistics, computed from the LOADED artifact.
    - Method `get_pages_related_to_page` (Line 4177) — PANEL-02: shared_text alignments touching this page, from EITHER
    - Method `get_evidence` (Line 4224) — PANEL-03: every evidence row for a claim (offsets + text_layer +
    - Method `_query_excerpt_for_identification` (Line 4267) — The excerpt row for `identification_id`, projected through
    - Method `_decode_excerpt_row` (Line 4306) — Decode the stored JSON highlight intervals, IN PLACE, and return the
    - Method `_query_excerpts_for_identifications` (Line 4322) — `{identification_id: projected excerpt row}` for a SET of ids, read
    - Method `get_excerpts_for_identifications` (Line 4394) — `{}`-on-failure wrapper, mirroring `get_excerpt_for_identification`'s
    - Method `get_excerpt_for_identification` (Line 4412) — LEGACY LIST CONTRACT (mirrors `get_work_witnesses`): `[]` on EVERY
    - Method `get_excerpt_enveloped` (Line 4434) — The text-vs-text excerpt in the CLOSED four-key envelope (D-13):
    - Method `get_work_witnesses` (Line 4460) — DATA-10 unit x work projection: witnesses of ``work_id``, one row
    - Method `_query_work_expansion` (Line 4530) — The expansion's rows AND its EXACT total -- ``(rows, total)``.
    - Method `get_work_expansion_enveloped` (Line 4630) — PANEL-02's expansion in the CLOSED four-key envelope (D-13):
    - Method `_acquire_slot` (Line 4734)
    - Method `_executor_for` (Line 4764) — This budget class's OWN threadpool, `max_workers` == its capacity.
    - Method `_acquire_heavy_slot` (Line 4780) — The heavy budget, by its original name (kept: it is what the
    - Method `_run_off_loop` (Line 4793)
    - Method `_browse_timeout` (Line 4856)
    - Method `_work_timeout` (Line 4859)
    - Method `_browse_cached_call` (Line 4867)
    - Method `get_version_async` (Line 4906)
    - Method `excerpts_available_async` (Line 4909) — The async shape of `excerpts_available` -- a thin off-loop wrapper,
    - Method `get_band_precision_async` (Line 4919)
    - Method `get_band_precision_collection_async` (Line 4927)
    - Method `get_band_claim_counts_async` (Line 4934)
    - Method `get_claims_for_page_async` (Line 4937)
    - Method `get_pages_related_to_page_async` (Line 4955)
    - Method `_enveloped_off_loop` (Line 4975) — Run an enveloped SYNC callable off the loop and classify its failure
    - Method `get_claims_for_page_enveloped_async` (Line 5020) — The async shape of `get_claims_for_page_enveloped` -- a thin wrapper
    - Method `get_manuscript_works_enveloped_async` (Line 5033)
    - Method `get_related_page_count_enveloped_async` (Line 5045)
    - Method `get_related_pages_enveloped_async` (Line 5055)
    - Method `get_locus_units_enveloped_async` (Line 5066)
    - Method `get_findings_enveloped_async` (Line 5074) — Heavy by design: the corpus-wide query gets a bounded-concurrency
    - Method `get_launch_stats_enveloped_async` (Line 5103) — The async shape of `get_launch_stats_enveloped` (ruling U).
    - Method `get_findings_facets_enveloped_async` (Line 5131)
    - Method `collect_findings_for_export_async` (Line 5156) — The export collector, off the loop, on the EXPORT budget.
    - Method `run_off_loop` (Line 5191) — PUBLIC alias of the off-loop dispatch discipline, for the web
    - Method `get_evidence_async` (Line 5212)
    - Method `get_excerpt_enveloped_async` (Line 5219) — The async shape of `get_excerpt_enveloped` -- a thin wrapper over
    - Method `get_work_witnesses_async` (Line 5262)
    - Method `get_work_expansion_enveloped_async` (Line 5276) — The async shape of `get_work_expansion_enveloped` -- a thin wrapper

## shared/discovery_surface_projection.py

- **Function** `is_forbidden_surface_field` (Line 97) — True when `key` may never appear in surface-bound output.
- **Function** `_assert_allowlist_safe` (Line 463) — Raise if `fields` names a forbidden field or repeats one.
- **Function** `_project` (Line 494) — Project `row` onto exactly `fields`.
- **Function** `surface_safe_claim` (Line 504) — The panel row a surface may receive (PANEL-01/02).
- **Function** `surface_safe_work_summary` (Line 509) — One "elsewhere in this manuscript" work row (D-13h).
- **Function** `surface_safe_related_page` (Line 514) — One unevaluated candidate alignment (D-11a).
- **Function** `surface_safe_finding` (Line 519) — One corpus-wide findings row, in any of the three offered units (A-6).
- **Function** `surface_safe_expansion` (Line 524) — One "Other manuscripts matching <work>" expansion row (PANEL-02).
- **Function** `surface_safe_launch_shade` (Line 529) — One launch contribution-shade row (ruling U, plan 136-22).
- **Function** `surface_safe_facet` (Line 534) — One domain / author / work facet row.
- **Function** `surface_safe_locus_unit` (Line 539) — One addressable unit offered by the work-specific range control.
- **Function** `surface_safe_excerpt` (Line 544) — One text-vs-text `discovery_excerpt` row (`PLAN-textvtext-excerpts.md`).
- **Function** `_rate_or_interval_violation` (Line 643) — The reason `value` is a rendered rate/interval, or None.
- **Function** `_walk_nodes` (Line 656) — Yield `(path, key, value)` for EVERY key/value pair reachable in `node`.
- **Function** `_assert_surface_safe` (Line 678) — Re-check what the projection already guarantees.
- **Function** `make_envelope` (Line 747) — Build the ONE shape every Discovery read returns to a surface.
- **Function** `ok_envelope` (Line 787)
- **Function** `unavailable_envelope` (Line 794) — The sidecar is not serving: flag off, asset absent, loader not ready.
- **Function** `timeout_envelope` (Line 799) — The query exceeded its budget -- distinct from `unavailable`, because the
- **Function** `busy_envelope` (Line 805) — Bounded concurrency rejected this call -- distinct from both above.
- **Function** `is_outage` (Line 810) — True when the envelope reports an outage rather than a genuine result.

## shared/discovery_visibility.py

- **Function** `_corpus_code_to_visibility` (Line 93) — Fail-closed mapping from a raw `source_corpus` CODE (never a
- **Function** `assertion_visibility` (Line 113) — D-22's FIRST axis: the visibility of the DISPLAYED ASSERTION -- derived
- **Function** `identity_visibility` (Line 143) — D-22's SECOND axis: the visibility of the DISPLAYED WORK's own
- **Function** `is_public` (Line 161) — The ONE public-eligibility rule (D-22): the conjunction of BOTH axes.
- **Function** `_vis01_launch_scope_predicate` (Line 185) — VIS-01's OWN launch-scope shortcut, reproduced LITERALLY as a
- **Function** `reconcile_launch_scope` (Line 212) — Reconcile VIS-01's launch-scope shortcut against the D-22 two-axis

## shared/passage_index.py

- **Class** `IndexFormatError` (Line 85) — Raised by build-side helpers; the reader never propagates it.
- **Class** `BuildCancelled` (Line 89) — Raised by build_index (and the corpus hasher it depends on) when a
- **Class** `PassageIndexClosed` (Line 94) — Raised by any access to a `PassageIndex` section after `close()`.
- **Class** `_ClosedSection` (Line 102) — Poison stand-in `PassageIndex.close()` swaps each of the five
    - Method `__getattr__` (Line 123)
    - Method `__getitem__` (Line 126)
    - Method `__len__` (Line 129)
    - Method `__iter__` (Line 132)
    - Method `__array__` (Line 135)
- **Function** `require_little_endian` (Line 143) — The packed layouts are little-endian by definition, not by accident.
- **Function** `pack_postings` (Line 151) — (pages, positions) -> uint8 array of POSTING_BYTES per posting.
- **Function** `unpack_postings` (Line 175) — uint8 POSTING_BYTES-per-posting array -> (pages, positions).
- **Function** `encode_stream` (Line 192) — Normalized letter stream -> uint8 letter indices (0..26).
- **Function** `decode_stream` (Line 205) — uint8 letter indices -> normalized letter stream.
- **Function** `decode_letters` (Line 216) — streams.bin bytes -> normalized letter stream, as ``decode_stream`` gives it.
- **Function** `layout_fingerprint` (Line 238) — The layout facts a reader must agree with before touching a byte.
- **Function** `write_manifest` (Line 253) — Write manifest.json last, after every data file is closed and sized.
- **Function** `_expected_sizes` (Line 265)
- **Class** `PassageIndex` (Line 279) — Memory-mapped reader. Construct via `open_index`, never directly.
    - Method `__post_init__` (Line 310)
    - Method `close` (Line 318) — Close every section's underlying mapping, then REPLACE the
    - Property `n_records` (Line 378)
    - Property `n_postings` (Line 382)
    - Method `df` (Line 385) — Postings for one gram code. Not distinct records -- postings.
    - Method `dfs` (Line 391) — Vectorised `df` -- the query budget needs all of them at once.
    - Method `postings_for` (Line 401)
    - Method `stream` (Line 410)
    - Method `record_id` (Line 419)
- **Function** `open_index` (Line 425) — Open an index, or return None. Never raises on a bad artifact.
- **Function** `diagnose_index` (Line 517) — Why would `open_index(index_dir)` return None? One human sentence.
- **Function** `csr_is_monotone` (Line 602) — True when `gram_offsets` is non-decreasing. Chunked, ~1 MB transient.
- **Function** `verify_csr_monotone` (Line 629) — Raising form, for the build/verify side.

## shared/passage_search.py

- **Class** `PassageHit` (Line 49) — `cores`: every accepted candidate's matched core on both sides, `(q0, q1, r0, r1)`, before margin and merge (the Quoted texts rule reads them)
    - Property `separate_passages` (Line 77) — How many separate passages the record has, for the "min. chunk matches" filter: n_spans, or more when the record had more under one of the two rules alone.
- **Class** `QueryReport` (Line 59) — Everything that happened to the query. Ships in the result envelope --
    - Method `as_dict` (Line 81)
- **Function** `_admit_grams` (Line 86) — Select which query grams to expand, under the posting budget.
- **Function** `_candidates` (Line 168) — Diagonal two-hit with DISTINCT gram codes (spec section 6.1).
- **Function** `_judge` (Line 321) — One candidate under one (min_span, margin) pair: (span, too_short).
- **Function** `_merge_spans` (Line 363) — Accepted windows of one record merged on the query side.
- **Function** `_verify_and_merge` (Line 377) — Extend, align, accept, and merge per record; a candidate a shorter pair rejects is judged again by `ORDINARY_PAIR` when `PassagePolicy.fallback_pair` names it. Also returns the cores per record.
- **Function** `search_passage` (Line 338) — The full arrangement-C query. Returns (hits, report).

## shared/passage_normalize.py

- **Function** `nfc` (Line 71) — NFC-normalize. Offsets returned by norm_stream index THIS string.
- **Function** `norm_stream_fast` (Line 76) — Space-free normalized Hebrew letter stream. No offset map.
- **Function** `norm_stream` (Line 85) — Return (stream, offsets).
- **Function** `project_span` (Line 102) — Map stream span [start, end) back onto orig_text, with `pad` context.
- **Function** `gram_codes` (Line 120) — uint64 base-27 codes for every overlapping K-gram of `stream`; `k` (1..13) for other lengths.

## shared/passage_quoted.py

The Quoted texts rule of a letter-level search (spec section 9.4): a record
matched only inside the stretches of the query the quoted text contains is
filtered. `quoted_mask` marks those stretches (12-letter seeds, 8-letter
runs beside one, within 30 letters, in both texts); `has_own_text` asks whether some exact
5-gram match on a longest order-preserving chain of a hit's cores lies
outside them. The normalized quoted text and the masks are cached by content.

- **Class** `CitedText` — A normalized cited text, keyed by its content.
    - Method `mask` — `quoted_mask(q_stream, self.stream)`, cached by content.
- **Function** `cited_text` — The cited text normalized once per content: length plus a digest of the text as key.
- **Class** `_Found` — where the query's 8- and 12-grams occur in the cited text: `low` / `seed` per query start, `at_low` / `at_seed` their cited positions.
- **Function** `_scan` — one chunked pass over the cited text that fills a `_Found`.
- **Function** `_beside` — some occurrence of the 8-gram lies within 30 letters of some occurrence of the seed, on the given side.
- **Function** `quoted_mask` — Read-only bool array over `q_stream`: True on letters inside a quoted stretch.
- **Function** `exact_matches` — Every exact K-gram match (p, r) inside one core.
- **Function** `on_longest_chain` — The matches that lie on SOME longest chain strictly increasing in both p and r.
- **Function** `has_own_text` — True when the record matched some K letters of the query outside the mask.
- **Function** `clear_caches` — Forget every cached cited text and mask (tests).

## shared/passage_policy.py

- **Function** `_boundary_one_sided` (Line 48)
- **Function** `_boundary_two_sided` (Line 54)
- **Constant** `ORDINARY_PAIR` (Line 65) — (40, 30): every width preset's (min_span, verify_margin), and the rule a candidate past `short_rule_cap` is judged by.
- **Class** `PassagePolicy` (Line 69) — Everything about a query that can change its results.
    - Method `__post_init__` (Line 122)
    - Property `policy_id` (Line 146) — Content hash over every field. Stable across processes and runs.
    - Method `as_dict` (Line 174)
    - Method `max_density` (Line 181)
    - Method `pair_for` (Line 199) — The (min_span, verify_margin) the n-th verified candidate is judged by: the policy's own up to `short_rule_cap`, `ORDINARY_PAIR` after.
    - Method `fallback_pair` (Line 206) — `ORDINARY_PAIR` when `ordinary_fallback` is on and a second judgement could change a verdict, else None: a shorter length then returns everything the ordinary one does.
    - Method `least_span` (Line 219) — The shortest window any pair this policy judges by can accept: a query shorter than this cannot match at all.
    - Method `accepts` (Line 194)
    - Method `record_floor` (Line 200) — The least score a record needs for this query: min_record_letters,
- **Constant** `SHORT_RULE_CAPS` (Line 434) — Per depth, how many candidates a shorter pair judges by its own rule: 3,000 at normal (since 2026-12-02, when normal's `verify_cap` went to 50,000); deep and deepest, all.
- **Function** `compose` (Line 439) — A width preset plus a passage-length profile plus a search depth,
- **Function** `_with_depth` (Line 468)
- **Function** `compose_stages` (Line 483) — The policies a search at `length` runs, in order: one for an ordinary length, two for a staged one (`STAGED_LENGTHS`), its reference first.
- **Function** `get_preset` (Line 513)

## shared/passage_stages.py

The two searches of a staged passage length ("Also very short passages"),
merged. Pure -- no index, no I/O. The apps run the reference search and the
shorter one themselves (so the first group can show while the second runs);
this module decides what "found only by the second search" means: membership
by manuscript, evidence by page, nothing fused again, and a capped reference
refused.

- **Function** `merge_stages` — the reference result untouched plus `stages`: the additions (`main`, `filtered`, `manuscripts`), new pages or passages for manuscripts already found (`evidence`), `status` and `qualifiers`

## web/pages/parallels_stages.py

The Parallels page's side of a staged length: `capture` keeps the first
search's rows with their windows (the page's compaction drops them),
`run_extra` runs the second search for each witness in the research worker
(`get_passage_searcher(..., stage=1)`) after the first list is drawn, `merge`
re-merges over the witnesses now on the page, `render_group` draws the group
"Found only in very short passages" with its count, Show button and notes,
and `evidence_slot` puts what the second search found in a listed manuscript
under that manuscript's entry. Not kept when the page reloads (it says so).
Each draw also puts the group into the page's downloads (`_publish`, through
`web/export_state.py::set_parallels_stage_groups`, only for the search the
payload holds); `publish_again` repeats it after the page republishes them.
Excel, Word and JSON write the rows after the first list.

## desktop/parallels_tab.py

The desktop Parallels Search tab's pieces kept out of `genizah_app.py`, which
only wires them in. `note_former_name` adds "Formerly Composition Search" to
the side menu's and the tab's hover; `RUN_STYLE` is the run button (Search) at
rest. `make_search_again_link` builds the quiet "Search again with the results"
link under the results, beside List; `update_search_again_link` (behind
`GenizahGUI._update_recursive_button_state`, on every render and tick) shows it
only once a chunk search has results (`search_again_offered`, never in
letter-level mode, where the Witnesses window's "Run auto-expand now" does the
job) and says whether it uses the ticked results. `add_results_menu` gives the
results tree its right-click menu (`context_actions`: Open, and Search again
with the ticked results); `search_again_tip` is the link's tooltip, by kind.

## desktop/passage_staged.py

The Composition Search's side of a staged length. `wrap` gives a run a
`StagedSearcher` (the first search, then the second, answering with the
first, so the existing threads run unchanged); second results are kept by
text under the window's witness cache key, and a cached witness whose second
search did not finish is searched again. `absorb` merges after the run into
`comp_stage`, `comp_stage_added`, `comp_stage_filtered` (manuscripts only the
second search found, in its filtered bucket), `comp_stage_evidence` and
`comp_stage_evidence_filtered` (further pages the second search filtered);
`add_groups` draws them as collapsed groups (grouped and flat views), the
filtered ones apart in amber; `export_groups`
gives them to every export format, ticked rows or all; `refuse_conditions`
refuses conditions with a staged length.

## shared/passage_cues.py

Marked words in a letter-level search. A word or phrase in the source text
with one asterisk on each side (`*השעירים*`) is a marked word: `parse_cues`
gives the text without the marks (what is searched, so the marks never change
the results) and each word with its place in the normalized stream. Parsing
is per line and conservative: an odd count of asterisks, or a pair that is
not around a word (`MIN_CUE_LETTERS` normalized letters), leaves the line as
typed. `find_cue_hits` finds each word, as an exact substring of the page's
normalized stream, within `CUE_RADIUS` (24) letters of a verified match's
page windows. `has_cue_hit` is the filter's test; `merge_cue_hits` joins
fused contributors' finds. Called by
`shared/passage_parallels.py::PassageSearcher.search_composition_logic(mark_cues=True)`
and `shared/passage_fusion.py::fuse`.

## web/pages/parallels_cues.py

The Parallels page's side of marked words: `placeholder` / `set_placeholder`
(the hint, under the paste prompt in the source box's placeholder while
letter-level search is chosen; `on_passage_mode_change` calls it), `bar` (the checkbox "Show only parallels with a marked
word nearby", off by default and for each new search, its count and a way
back when it leaves nothing), `keep` (the rows it lets through; the
very-short group and its evidence use it), `marked_by_evidence` (listed
manuscripts whose marked word is only in a very short passage under them: the
bar counts them and keeps each one's best row, so that passage shows; the bar
first merges for the witnesses as they are, `StageRun.remerge`) and `stale`
(the bar's count or list must be drawn again because those changed, or it was
not drawn and the very short passages of an empty first list were checked;
`parallels_stages._redraw`),
`badge` and `block` (a parallel's mark and its words with their excerpts).
The page's rows keep `cue_hits` through `web/export_state.py`'s compaction,
bounded; no download writes them.

## desktop/passage_cues_view.py

Composition Search's side of marked words: `placeholder` / `set_placeholder`
(the hint, under "Paste source text..." in the text box's placeholder while
the letter-level options are shown; `GenizahGUI._set_passage_options_visible`
calls it), `add_filter` (the checkbox among the letter-level options), `absorb` (shows the checkbox,
unticked, after a search that looked for marked words), `only` (read into
`FilterState.cue_only`), `mark` / `tooltip` (the score cell), `mark_html` /
`source_html` / `clean_text` (the Manuscript Viewer's highlights and the
composition pane without the marks).

## shared/option_help.py

What each search option does, for its "?" help: the Search tab's mode list, Variants level and
Responsa row, and the options of the Composition / Parallels page, one copy of the text for both apps and both Help pages
(2026-12-03). Every string is an English translation
key; no figures and no description of the engine. Tests: `tests/test_option_help.py` (Help.html
word for word, both languages; the choices against the controls; no figures but "120 letters"
and "50 or more").

- **Class** `Entry` / `Line` — an option (name, lead line, Help anchor) and its lines: a choice's
  line under the control's own label and value, or a line for one app only (`DESKTOP` / `WEB`),
  `warning` for the desktop's red deep-search line
- **Constant** `ENTRIES` / `BY_KEY` / `SEARCH_TAB` / `RESPONSA` / `METHOD` / `LETTER_LEVEL` /
  `CHUNK` — the options, and the Help pages' order; `search_tab_mode` names the Search tab's modes
  by the website's values (`desktop/catalog_search.py::MODE_VALUES` gives each desktop row its
  value); `variant_options` the levels by `shared/variants.py::variant_preset_of`'s
- **Method** `Entry.lines_for(app, offered)` — this app's lines; with `offered`, only the choices
  the control has, in its order (Catalog only where the list offers it); `Entry.find(app,
  match)` — the line under a label (or an unlabelled one by its start): a control's tooltip
- **Function** `strings` — every translation key the table uses
- **Function** `help_markdown` — the entries as the web Help's Markdown list
- **Function** `ltr(text)` / **Constant** `LRI`, `PDI` — *text* between a left-to-right isolate
  and its end, so a sign or a pattern keeps its order in a Hebrew line (`\b`, not `b\`); Qt and the
  browsers honour them, where Qt ignores `<bdi>`. The regular-expression guide's Hebrew lines carry
  them around each pattern with a Latin letter in it, and Help.html as `&#x2066;`/`&#x2069;`
- **Function** `shown_label(ln, tr)` / **Constant** `SIGN_LINES` — a line's label as every popup
  and Help shows it: the guide's signs (its labelled lines) kept left to right
- **Constant** `REGEX_CHOICE` / `STANDARD_CHOICE` — the mode list's label while Regex is chosen;
  the Advanced row's Standard label (naming the Responsa Project)
- **Function** `advanced_caption(tr)` / **Constant** `ADVANCED_ALSO` — the lines under Advanced in
  both mode lists, one a line: "Responsa Project style /" and "Regex"
- **Function** `label_html(ln, tr, sign_style, pad)` — a label as both popups show it: a sign in a
  code box with no colon after it (a colon read as part of the sign), any other label in bold with
  a colon. `help_markdown` gives a sign as a code span (the web Help's `.help-md code` rule in
  `web/static/common.css` boxes it) and Help.html as `<li><code>`

## desktop/option_help.py

The desktop's "?" beside a search option and its popup (`QFrame` popup: name, lead, one line per
choice with the current one ticked, "Learn more" opening Help at the option's anchor). Tests:
`tests/test_option_help_gui.py`.

- **Function** `wrap` — the control and its "?" (and its name, for the letter-level dropdowns) as
  one row item; the item follows the control's own hide and show (`HideToParent` /
  `ShowToParent`), so `_apply_passage_mode_ui` and `_set_passage_options_visible` still hide the
  control itself
- **Function** `describe` — the control's one-line tooltip and accessible description (the lead),
  and each dropdown item's own line as its tooltip
- **Function** `help_button` — a "?" alone, for a row of controls sharing one entry (the
  Responsa switches), `current` returning the value to tick; `variant_level_button` — the
  Variants level's, ticking the level of the pair count shown; `line` — one line, translated, as
  a control's tooltip
- **Class** `HelpButton` / `OptionPopup`; **Function** `popup_html`, `current_value`,
  `offered_values` (a combo's values in the order its rows are shown), `lead`

## web/components/option_help.py

The web's "?" beside a search option: a `help_outline` button with an `aria-label`, opening a
Quasar menu (stays open on a phone, Escape closes it) with the same lines as the desktop's, the
current choice ticked, and "Learn more" opening `/help#help-<anchor>` in a new tab. Counted (2026-12-09):
PostHog `option_help_opened` (`key`, `page`) when the menu opens, `option_help_learn_more`
(`key`) on "Learn more". Tests: `tests/test_option_help_analytics.py`.

- **Function** `button` — the "?" and its menu; `for_select` — in a select's `after` slot, with
  the lead as the select's tooltip, describing the select's own options (`aliases`: the Search
  page's Variants levels, `VARIANT_LEVELS`, are its one Variants choice); `heading` — a slider's
  or a number's name with its "?"
- **Function** `lead` / `choice_lines` / `line` — the lead line, each choice's line by value
  (the paragraph-mode line under the radio), and one line by label (a control's tooltip)
- **Function** `help_link(anchor)` — a dialog's "?": a link button to `/help#help-<anchor>` in a
  new tab, so the dialog stays as it is (the Tabular Search builder's, `help-tabular`)

## shared/arabic_normalize.py

- **Function** `ja_letters` (Line 57) — (letter, dotted) for each Hebrew letter of one word: finals folded, the dot read
- **Function** `is_abbreviation` (Line 70) — Gershayim, or a quote mark after a letter that takes no dot (ב׳כ׳ר׳, ר').
- **Function** `readings` (Line 85) — Every Arabic skeleton a Judeo-Arabic word may be, plain letters first, the last
- **Function** `_readings` (Line 98)
- **Function** `strip_harakat` (Line 124) — NFC, then the Arabic vowel signs, shadda, sukun, tanwin and Quranic marks removed.
- **Function** `skeleton` (Line 129) — The frequency key of an Arabic word: harakat and tatweel dropped, the hamza seats
- **Function** `arabic_tokens` (Line 136) — Surface Arabic words of a text, harakat dropped (hamza kept).
- **Function** `root_key` (Line 145) — A root key, so the dictionaries' spellings meet: Arabic letters only, every hamza
- **Function** `strong_letters` (Line 163) — The root key's letters that are neither hamza nor weak, doubles collapsed.
- **Function** `buckwalter_to_arabic` (Line 179) — The consonants of a Perseus-Buckwalter string in Arabic script (vowels dropped).

## shared/blau_normalize.py

- **Function** `stacked_variant` — every way to a match needs a spelling the word lacks (`mater`/`interchange`) and a form the entry lacks (a `source_` step): another word (ממלוך -> ממלכה̈), dropped by both lookups (2026-11-16)
- **Function** `strip_site_diacritics` (Line 78) — The site's own "strip diacritics": exactly its regex, nothing more.
- **Function** `strip_marks` (Line 83) — NFC, then every combining mark (category Mn, Mc, Me) removed.
- **Function** `fold_finals` (Line 90)
- **Function** `ja_words` (Line 94) — The Hebrew-letter words of ``text`` after marks, quote marks and finals are folded.
- **Function** `normalize_ja` (Line 106) — The lookup key of a Judeo-Arabic form or of a corpus token: see the module docstring.
- **Function** `normalize_arabic` (Line 114) — The lookup key of an Arabic-script spelling: NFKC, marks and tatweel dropped,
- **Function** `_peel_prefixes` (Line 134)
- **Function** `_peel_suffix` (Line 149)
- **Function** `candidate_stems` (Line 157) — Normalized lookup candidates for one corpus word, the word itself first, then with
- **Function** `elided_article_stems`; **Constant** `MIN_ELIDED_STEM` — a word whose article lost its alif after a preposition (בלסלאם -> סלאם, ללנאס -> נאס), read by a lookup only when the word as written reaches nothing, and by `shared.ja_expression.query_keys` (the reader's words in the expression search); never in `candidate_stems`, the sidecars' keying (2026-11-12)
- **Function** `lookup_stems` — `candidate_stems` for a dictionary lookup, a ת a pronoun suffix was peeled from also read as ה (סלאמתך -> סלאמה); the expression search keeps `candidate_stems`, the sidecars' keying (2026-11-12)

## shared/arabic_method.py

- **Function** `backoff_count` (Line 35) — The count of the commonest stem left when a proclitic and a pronoun are
- **Function** `rank_readings` (Line 50) — (skeleton, count) of the word's attested readings, best first.
- **Function** `_proclitic_layers` (Line 78) — How many proclitics a peeled prefix is: و/ف, then ب/ل/ك, then the article (لل is two).
- **Function** `form_roots` (Line 90) — Roots of a reading through Lane's headwords: the reading, or the reading with
- **Function** `strip_roots` (Line 126) — Root keys an Arabic word may come from: peel a proclitic, a pronoun, an
- **Function** `closed_class_roots` (Line 169) — v4: a closed-class word, alone or after a conjunction (و, ف), is the table's: its roots in
- **Function** `reading_roots` (Line 178) — The roots of one reading, best first, by method ``version``: the closed-class table (v4),

## shared/arabic_service.py

- **Function** `_head_shapes` — a reading as a Lane headword cites it (أيضا -> أيض, طالبته -> طالبه, استقر -> استقرر): which entries are matched and first, never which root; `LaneEntry.full`, `MAX_ENTRIES` a bound (a root carries all its entries) (2026-11-11)
- **Function** `lane_enabled` (Line 92) — The ``LANE_DICTIONARY_ENABLED`` kill switch, read on every call (default on).
- **Function** `entry_url` (Line 100) — One Lane entry on Ephraim Meiri's site.
- **Function** `root_url` (Line 105) — Lane's entries under a root on Ephraim Meiri's site (a headword search in Lane).
- **Function** `default_sidecar_path` (Line 110) — Where the sidecar lives: the user's updated copy first (as for the Blau, FGP and PGP
- **Class** `LaneReading` (Line 126) — One Arabic reading of the word: its skeleton, its commonest spelling in the word count
- **Class** `LaneEntry` (Line 135) — One Lane entry: the headword, the printed page, the text (cut at ``MAX_TEXT``).
- **Class** `LaneRoot` (Line 148) — One root the first reading may come from, with its entries.
- **Class** `LaneLookup` (Line 159)
    - Property `found` (Line 167)
    - Property `reading` (Line 171) — The reading the root cards are for: the first.
- **Function** `one_ja_word` (Line 182) — ``word`` is ONE Judeo-Arabic word: no space at all, and, NFC-normalized as ``ja_letters``
- **Function** `empty_lane` (Line 195)
- **Function** `_text` (Line 199)
- **Function** `_page` (Line 203)
- **Function** `cut_text` (Line 210) — ``text`` up to ``limit`` characters, ended at a space where one is near, and whether
- **Function** `lane_heading` (Line 223) — Which of a root key's Lane headings titles the card, when the key has several (Lane files
- **Class** `_FreqView` (Line 243) — The word count for one lookup: ``.get`` like a Counter, read from ``freq`` by key and kept
    - Method `__init__` (Line 247)
    - Method `__bool__` (Line 251)
    - Method `prefetch` (Line 254)
    - Method `_row` (Line 265)
    - Method `get` (Line 270)
    - Method `spelling` (Line 274)
- **Class** `ArabicService` (Line 279) — Read-only access to the Arabic sidecar. See the module docstring.
    - Method `__init__` (Line 282)
    - Method `_load_tables` (Line 325) — The small tables the method reads on every lookup, held in memory (as the gate's
    - Property `db_path` (Line 345)
    - Method `is_ready` (Line 348) — The sidecar is open and passed every check.
    - Method `is_available` (Line 352) — Ready AND the kill switch is on. The only question a surface asks.
    - Method `meta` (Line 356)
    - Property `credit` (Line 360) — The Perseus credit line (D3), verbatim; shown on every Lane card.
    - Method `close` (Line 364)
    - Method `lookup` (Line 375) — What Lane has for one clicked or typed word. Hebrew letters are read as Judeo-Arabic;
    - Method `_matched_entries` (Line 445) — The entries of ``root_key`` whose headword is the reading, or the reading with a
    - Method `_forms_matching` (Line 462) — The entries whose headword is one of the shapes given (``_matched_entries`` tries the reading first, its other shapes only when it names none)
    - Method `_root` (Line 436)
- **Function** `_validate` (Line 467) — '' and the meta when the open file is one this reader serves; else the reason.
- **Function** `get_arabic_service` (Line 509) — The default service, created on first use (per-thread connections by default: safe under
- **Function** `reset_arabic_service` (Line 519) — Forget the default service (after the sidecar file is replaced).

## shared/blau_service.py

- **Function** `blau_enabled` (Line 117) — The ``BLAU_DICTIONARY_ENABLED`` kill switch, read on every call (default on).
- **Function** `entry_url` (Line 125) — The dictionary site's page for one entry.
- **Function** `dot_pattern` / `_dots_agree` — imported from `shared/ja_roots.py` since 2026-11-11 (still exported here)
- **Function** `stem_row_numbers` — a stems row's numbers from its column, shift and printed head together (2026-11-11)
- **Method** `BlauService.stem_pairs` / `root_stems` / `_stems` / `_stem_answer` — the (root, stem) pairs and each entry's stems, built once; a root typed with a stem ("דלל X") scoped to that stem's paragraph; `BlauCard.root_label` / `stems` / `stem`, `BlauLookup.stem` / `stem_missing` (2026-11-11)
- **Method** `BlauService._name_position` — which of its names a root or sub-entry hit matched: an entry named first by the word before one giving it as a later name (2026-11-11)
- **Method** `BlauService.borrow` / `_borrow` — after Blau's own cards, a card for each entry of a root Friedman or Lane gives (`BlauCard.borrowed`: the source and its evidence); the entry spelled with the same dots where several share the letters; their examples and quotes give way; Blau's own cards put the entry another dictionary names first, whichever key reached it (ויכון: כון; ואלקול: קול before טלע) (2026-11-11)
- **Method** `BlauService._open_on_word_stem` — a borrowed card opens on the stem the word's shape gives (`ja_verb_forms.word_stems`, exactly one); a word that fits none shows the senses outside the stem paragraphs first (`_CardBuild.nouns_first`, אלחרוף) (2026-11-11)
- **Method** `BlauService._verb_form_builds` / `_verb_form_suggestions`; **Function** `verb_form_kinds` / `verb_form_stem_kinds` — the cards found by verb form when the word itself reaches no entry (`BlauCard.verb_form` / `kind`, `MATCHED_VERB_FORM`); beside its own cards, the roots as `BlauLookup.suggestions` (root, stem; `MAX_SUGGESTIONS`); kinds from `BLAU_VERB_FORM_KINDS` (default `DEFAULT_VERB_FORM_KINDS` A,B,D; set empty: off), opened on the stem for `BLAU_VERB_FORM_STEM_KINDS` (default A,D); `lookup(verb_forms=, verb_form_stems=)` overrides the switches (PR 3, 2026-11-11)
- **Function** `arabic_key` (Line 165) — One Arabic spelling as a lookup key: ``normalize_arabic``, the dictionary's
- **Function** `arabic_keys` (Line 176) — The keys of a stored Arabic spelling: one per alternative (the dictionary
- **Function** `arabic_candidates` (Line 187) — A typed Arabic word's candidates: the word, then without a conjunction
- **Function** `default_sidecar_path` (Line 204) — Where the sidecar lives: the user's updated copy first (the desktop
- **Class** `BlauSense` (Line 222) — One form under an entry: the dictionary's own text, spelling, binyan,
- **Class** `BlauCard` (Line 243) — One dictionary entry (a root) that a candidate key hit.
- **Class** `BlauExample` (Line 263) — An entry whose example phrases contain the key: it defines another word.
- **Class** `BlauLookup` (Line 272)
    - Property `found` (Line 284)
- **Function** `empty_lookup` (Line 288)
- **Class** `_CardBuild` (Line 294) — A card while its hits are collected: one scope (an entry, or one of its
    - Method `__init__` (Line 301)
- **Function** `_text` (Line 313)
- **Function** `_page` (Line 317)
- **Function** `_has_content` (Line 324)
- **Class** `BlauService` (Line 328) — Read-only access to the Blau sidecar. See the module docstring.
    - Method `__init__` (Line 331)
    - Property `db_path` (Line 376)
    - Method `is_ready` (Line 379) — The sidecar is open and passed every check.
    - Method `is_available` (Line 383) — Ready AND the kill switch is on. The only question a surface asks.
    - Method `meta` (Line 387)
    - Property `credit_he` (Line 391) — The site's own credit line (ruling (a)); shown on every surface.
    - Property `credit_en` (Line 396)
    - Method `close` (Line 399)
    - Method `lookup` (Line 410) — What the dictionary has for one clicked or typed word. A word with
    - Method `_arabic` (Line 438) — arabic_key -> the hits it reaches: entries and sub-entries by their
    - Method `_lookup_arabic` (Line 468)
    - Method `_lookup` (Line 483)
    - Method `_add_hit` (Line 545) — One hit into its card. ``row`` is a ``forms_norm`` row, or the same
    - Method `_finish` (Line 574)
    - Method `_sense` (Line 619)
    - Method `_root` (Line 639)
    - Method `_target_root` (Line 646) — A form's cross-reference target: a root, or a stem (then its root).
- **Function** `_validate` (Line 656) — '' and the meta when the open file is one this reader serves; else the reason.
- **Function** `name_alternatives` — the names a `forms.ja_text` column holds (headword and variants), one scope each; the builder and the gate split it the same way
- **Class** `BlauCitation` / `BlauPlace` / `BlauExpressionHit` / `BlauExpression` — the expression search's answer (2026-11-08); `BlauAnswer` is a lookup or an expression
- **Method** `BlauService.expressions_available` — the open file carries the `tokens` table (schema 1.1.0; a 1.0.0 file is served without it)
- **Method** `BlauService.answer` — what the panel asks: one word a lookup, several words an expression search (or the lookup on a 1.0.0 file), a root with a typed stem ("דלל X") that stem; `stems=False` (words clicked or selected in the manuscript, and the gap control) reads no stem, as `FriedmanService.answer`
- **Method** `BlauService.expression` / `_expression` / `_place` / `_hit` — the search over the `tokens` table, tiered by `shared.ja_expression.tiered`
- **Function** `get_blau_service` (Line 692) — The default service, created on first use (per-thread connections by
- **Function** `reset_blau_service` (Line 702) — Forget the default service (after the sidecar file is replaced).

## shared/cudl_identity.py

- **Function** `cudl_label_to_shelfmark` (Line 58) — Convert a CUDL manifest label to a human-readable shelfmark.
- **Function** `_signature` (Line 103) — Letters merged between numbers (so ``Ja`` == ``J-A``), numbers as integers.
- **Function** `label_signature` (Line 119) — Structure of a CUDL label: ``MS-TS-00008-J-A-00002`` -> ('TS', 8, 'JA', 2).
- **Function** `_generic_tokens` (Line 126)
- **Function** `_mosseri_tokens` (Line 143)
- **Function** `_name_tokens` (Line 155)
- **Function** `name_signature` (Line 166) — Structure of a catalogue name, or None when it is not a form we can read whole.
- **Function** `_readable` (Line 177)
- **Function** `candidate_key` (Line 185) — The ``normalized_shelfmark`` every label with this structure carries.
- **Function** `guess_label` (Line 191) — The CUDL label spelled the way the name is written (``T-S Ar.18(1).6`` ->
- **Function** `label_from_url` (Line 201) — ``https://cudl.lib.cam.ac.uk/view/MS-TS-00001-00001/2`` -> ``MS-TS-00001-00001``.
- **Function** `viewer_url` (Line 209)
- **Function** `manifest_url_for` (Line 213)
- **Function** `match_name` (Line 217) — One name -> ``{'status': 'match'|'ambiguous'|'none', 'label', 'manifest_url', 'labels'}``.
- **Function** `resolution_is_current` (Line 238) — True when ``res`` is a final resolution made by this revision of the rules.
- **Function** `cached_decision_stale` (Line 243) — True when ``meta_mgr``'s cached entry for ``sys_id`` has no current Cambridge
- **Function** `unavailable` (Line 253) — No answer yet (catalogue still loading, sidecar unreadable). Carries no
- **Function** `_result` (Line 262)
- **Function** `_resolve_record` (Line 276) — The CUDL item a catalogue record links to.
- **Function** `resolve_record` (Line 358) — See ``_resolve_record``; the result also carries ``marc_label``, the item the

## shared/keyboard_layout.py

- **Function** `map_keys_to_hebrew` (Line 40) — *text* read key by key on the Hebrew layout, or None when a character
- **Function** `is_latin_query` (Line 55) — ASCII with at least one Latin letter: what a wrong-layout query looks like.
- **Function** `layout_suggestion` (Line 60) — The Hebrew a Latin-script query spells on the Hebrew layout, or None.

## shared/whats_new_history.py

- **Function** `version_key` (Line 46) — ``'9.13.1'`` (or ``'v9.13.1'``) -> ``(9, 13, 1)``; anything else raises ValueError.
- **Function** `_for_app` (Line 54) — A copy of ``release`` with only the items ``app`` shows (all of them for None);
- **Function** `releases` (Line 63) — Every release, newest first; with ``app``, only the items that app shows, and only
- **Function** `releases_between` (Line 76) — The releases after ``since`` up to and including ``upto`` (no upper bound when
- **Function** `localize` (Line 86) — One release in one language: ``{'version', 'date', 'apps', 'title', 'sections'}``,
- **Function** `app_note` (Line 106) — The label to show beside an item that is in one app only (English key), else None.
- **Function** `problems` (Line 116) — Everything wrong with the entries, one sentence each (empty when they are sound).
- **Function** `to_public` (Line 166) — A release as ``GET /api/whats-new`` serves it (both languages).
- **Function** `from_public` (Line 178) — The releases in a ``GET /api/whats-new`` answer, checked; raises ValueError on

## desktop/version_history.py

- **Function** `render_html` (Line 44) — The releases as the dialog's HTML: a heading per version, then its categories.
- **Class** `ReleaseNotesThread` (Line 71) — Fetches the entries between two versions from the website, off the UI thread.
    - Method `__init__` (Line 79)
    - Method `run` (Line 84)
- **Function** `_strip_v` (Line 102)
- **Class** `VersionHistoryDialog` (Line 106) — The history (``releases`` given) or, with ``update_to``, the changes since this
    - Method `__init__` (Line 110)
    - Method `done` (Line 179) — Closing while the fetch still runs hands the thread to the keeper (a dropped
    - Method `set_releases` (Line 192)
    - Method `set_loading` (Line 196)
    - Method `set_failed` (Line 199)
    - Method `_on_notes` (Line 203)
    - Method `_open_release_page` (Line 211)

## web/pages/whats_new.py

- **Function** `_release` (Line 40)
- **Function** `create_whats_new_page` (Line 58) — The page body (the route in web/main.py adds the head and the layout).

## shared/ja_expression.py

The expression search the Judeo-Arabic dictionaries share (2026-11-08): several words selected on /browse or
typed in the panel's box, found in order inside one name or one quotation of a dictionary's own text, within
a gap. Friedman's reader and Blau's import it; their sidecar builders write its keys into their `tokens` tables.

- **Constant** `KEYING_VERSION` — the keying rules as a number a sidecar's `meta.keying_version` carries; the readers pin it
- **Constant** `MAX_EXPRESSION_WORDS` / `MAX_GAP` / `DEFAULT_GAP`; **Function** `clamp_gap`
- **Function** `lookup_key` / `word_keys` / `scope_keys` — a word's own key and its clitic alternatives; `(position, key, peeled)` rows for a scope's printed words
- **Function** `short_remainder` / `preposition_stems` / `is_function_word`; **Constant** `FUNCTION_WORDS`, `PREPOSITIONS`, `MIN_EXPRESSION_STEM`
- **Function** `ordered_match` — the tightest ordered match within the gap (a contiguous occurrence after a gapped one wins)
- **Class** `ExpressionComponent` / `ExpressionPlace` — which printed word carried which typed word; one scope holding the expression
- **Function** `components_for` — the matched positions and components of one scope, or None when the rows and the text disagree
- **Function** `tiered` — the units ranked: the name that IS the expression, then names holding the words in order, then the rest; function words only stand together among strangers
- **Function** `friedman_service.construction_head`; **Constant** `friedman_service.FRAME_TOKENS`; **Field** `FriedmanUnit.entry_root` — a Friedman sub-entry or stem paragraph printed without its root ("VIII -ה" under שכו) carries its entry's root, is drawn root, stem, construction (`friedman_panel.ROOT_CLASS` / `CONSTRUCTION_CLASS`) and is never reached as the word itself (2026-11-12)
- **Function** `quoted_runs` / `quoted_gap`; **Constant** `MAX_CONTEXT_QUOTED` / `NAME_WORDS` — when no name holds a run of `context_windows` word for word, the runs of plain words (no function word, no word of a name) searched with the selection's gap (at most the default) in names and quotations, at most three units (`BlauService.context`, `FriedmanService.context`; the lookups' `context_quoted`)
- **Function** `context_windows`; **Constant** `CONTEXT_SIZES` / `MAX_CONTEXT_WORDS` — the runs of three, then two, words beside a clicked word that hold it, never function words only; `BlauService.context` / `FriedmanService.context` search them with no word between and keep the units that NAME one (`answer(..., before=, after=)` puts them in `.context` and drops the word's own card or match for the same unit); /browse gets the words from the click script (`blau_lookup.js::wordsBeside`, `blau_panel.lookup_context`) and draws them first (`expression_panel.render_context`)

## shared/ja_roots.py

A typed root's dots and verb stems, shared by Blau's and Friedman's lookups (2026-11-11): the stem buttons on a
root's card and the typed shortcut "דלל X".

- **Constant** `DOT_LETTERS` / `DOT_ABOVE`; **Function** `dot_pattern` / `dots_agree` — the dot above however it is written (moved from `shared/blau_service.py`, which still exports them)
- **Constant** `STEM_NUMERALS`; **Function** `stem_numbers` — every stem number a label names ("IV/II" is II and IV, "(" none); `stem_label` — 4 -> "IV"
- **Function** `parse_stem` / `root_and_stem` — a typed stem (I to X or 1 to 10) beside a root with a Hebrew letter, either order; `stem_query` — what the box holds to open a root with a stem
- **Class** `StemPair` — one (root, stem) pair a dictionary lists, with the unit holding its paragraph and the entry it is under
- **Function** `strong_letters` / `carries_root`; **Constant** `SOFT_LETTERS` — a root's letters other than א ו י ה, and whether a key holds them in order: a Blau form (`FORM_KINDS`) counts only then, and a Friedman unit reached by a peeled key is left out otherwise and one the word itself reaches comes last (`FriedmanService._order_by_root`): "לה" written after אכ̇ד̇'s verb is no card of אכ̇ד̇
- **Class** `BorrowedRoot` / **Function** `borrowed_roots` — the roots the other dictionaries give for a word: Blau's OWN cards, Friedman's index matches and the entries headed by the word or its base form (never a sub-entry or stem paragraph: their heads are mostly phrases, `head_begins_with`), Lane's first root (`BORROW_BLAU`, `BORROW_FRIEDMAN`, `BORROW_LANE`); Blau's tab borrows from Friedman and Lane, Friedman's from Blau and Lane; never a card or match found by verb form (PR 3); `ja_root_of_arabic` — Lane's Arabic root in Hebrew letters as Blau spells a root (قول קול, جوب ג̇וב); `with_final_letters` — a lookup key with its final letters (2026-11-11)

## shared/dictionary_switch.py

The dictionaries' switches (`BLAU_`, `LANE_`, `FRIEDMAN_DICTIONARY_ENABLED`): on, off, or `editors`, a preview for a signed-in editor or admin before release (2026-11-11).

- **Function** `read_switch` / `serves`; **Constant** `ON` / `OFF` / `EDITORS` — a switch's value, read live, and whether it shows the dictionary to this reader
- **Method** `BlauService.served_to` / `FriedmanService.served_to` / `ArabicService.served_to` — ready and shown to this reader; `is_available()` stays the public answer (ready and on), and the lookups answer while the switch is not off (`_answering`). /browse (`_dict_served`), `web/keyboard_shortcuts.py::served_dictionaries(editor)` and Help ask with `GlobalAuthState.is_editor()`

## shared/ja_verb_forms.py

The forms of a verb stem of a three-letter root, and which listed stem a written word belongs to (plan section 4.2, PR 2's rules; 2026-11-11). Pure functions.

- **Function** `stem_forms` — every key one stem of a root may be written as: the table, the weak-root variants (doubled, hollow, final weak, first ו / א, VIII assimilation), the endings; none under three letters; a final weak letter dropped only before an ending (rules version 2; `bare_alone=True` is version 1)
- **Function** `word_stems` / `word_stem` — the listed stems whose forms hold one of the word's keys; `word_stem` only when exactly one does (קרר is I and II: none). Used to open a borrowed Blau card and a Friedman entry reached through its root on the word's stem (אסתקר: X)
- **Function** `verb_form_index` — every form key a dictionary's pairs may be written as, and the pairs that give it; `stem_forms`' keyword switches (`weak`, `assimilation`, `min_letters`) are the gate's mutation runs
- **Method** `BlauService.verb_form_index` / `FriedmanService.verb_form_index` — that index, built once from the open sidecar, only when a kind of card found by verb form is switched on (PR 2; used by PR 3); `web/main.py::_start_verb_form_prewarm` builds it in the background after startup for each dictionary served with a kind shown, so the first click does not wait
- **Constant** `PREFIXED` / `KINDS` / `MAX_VERB_FORM_CARDS` / `MAX_SUGGESTIONS`; **Function** `hit_kind` / `hit_rank` / `parse_kinds` / `switch_kinds` — a hit's kind (A to E, plan 6.1), the order of plan 4.4, a switch's value read as kinds, an environment switch read live (unset: its default; set empty: none) (PR 3, 2026-11-11)
- **Function** `suggested_roots` — the roots a word's verb forms give beside the entries it reached itself: the chips "Other possible roots" in both tabs, (root, stem) once each with its dots, of a kind shown, at most `MAX_SUGGESTIONS`
- **Function** `nominal_forms`; the `nominal` argument of `verb_form_cards`, `suggested_roots`, `word_stems`, `word_stem` — a word with the article (`shared.blau_normalize.article_candidates`) reaches a stem only as its participle or verbal noun (אלקאצ̇י is no perfect of III); Blau's root card it reaches by its name shows the noun senses first, Friedman's noun entry comes before the verb's
- **Class** `VerbFormCard` / **Function** `verb_form_cards` — one card per entry the word's keys reach by verb form, in plan 4.4's order: its kind (its best hit's), the stems the word fits, the one stem it may open on, its evidence ("אסתדלו (דלל X)"); the lookups and the gate share it (PR 3)

## scripts/measure_dictionary_stems.py

The gate of PR 2 (plan section 6; read-only, reports, sets no threshold): reach, first card and wrong-only on Friedman's index of forms (index route off) against today's lookup, today's wrong-only split by why; quotations under a listed stem that hold its generated form, misses explained; right share by stem, key and length; the offer rate on running text; the mutation runs; build time and memory (2026-11-11).

- **Function** `measure` / `summary` / `main` — the run; `--out` JSON of numbers and shapes, `--samples N` adds example forms (private repository only)
- **Function** `word_keys`, `cards_for` (plan 4.4's order: `ja_verb_forms.verb_form_cards` since PR 3), `restricted_index`, `score_forms`, `score_baseline`, `quotation_coverage`, `offer_rate`, `build_cost`, `has_root_letters`, `shape`

## scripts/draw_dictionary_stems_sample.py

The graded click sample's draw (plan section 6.1; read-only, writes to `--out`, the private repository): words of the Judaeo-Arabic editions in `pgp.db`, token-sampled with a seed, kept when the lookup shows a card found by verb form of a graded kind (A, B, D) until each kind has its quota in each dictionary (2026-11-11).

- **Function** `clean_word` / `eligible` / `editions` / `occurrences` / `context` — the population and a word's sentence
- **Function** `blau_answer` / `friedman_answer` (`blau_cards` / `friedman_cards`) — the cards found by verb form as the panel orders them, and how many cards the word itself reached
- **Function** `roots_to_grade` / `draw` / `stem_glosses` / `grading_item` / `batches` / `main` — the quota walk; what the grader sees (no dictionary, no kind)

## scripts/score_dictionary_stems_sample.py

The pass rule of plan 6.1 on the graded sample (2026-11-11): per dictionary and kind, wrong-only with its Wilson 95% bound, cannot-tell, first right, stem right, split by whether the dictionary also found the word itself; the second review's `review.json` replaces the grader's verdicts.

- **Function** `verdicts` / `judge` / `tally` / `score` / `load` / `summary` / `wilson_upper` — `MAX_WRONG_ONLY` 5%, `MAX_CANNOT_TELL` 25%, `MIN_STEM_RIGHT` 85%

## shared/friedman_service.py

- **Method** `FriedmanService.answer` — one word a lookup, several an expression search, a root with a stem the lookup with that stem chosen (2026-11-11)
- **Function** `head_begins_with` — does a head's first spelling begin with the key: the units headed by the word come before those listing it as another spelling (וצל, 2026-11-11); defined in `shared/ja_roots.py` since `borrowed_roots` uses it, importable from here
- **Method** `FriedmanService.stem_pairs` / `entry_stems` / `_stems` / `_lookup_stem` / `_dot_mismatch` — the (root, stem) pairs and each entry's stems, built once; a root typed with a stem; the dot typed as an apostrophe (2026-11-11)
- **Constant** `VIA_CHOSEN` — a match that is a chosen stem's paragraph; `FriedmanMatch.stems` / `root` / `stem` / `dot_mismatch`, `FriedmanLookup.stem` / `stem_missing`
- **Method** `FriedmanService.borrow` / `_borrow`; **Constant** `VIA_BORROWED` — after Friedman's own matches, the entries filed under a root Blau or Lane gives (`FriedmanMatch.borrowed`) (2026-11-11)
- **Method** `FriedmanService._word_stem_match` — an entry reached through its root (the index, or borrowed) opens on the stem the word's shape gives (2026-11-11)
- **Method** `FriedmanService._verb_form_matches` / `_verb_form_suggestions`; **Constant** `VIA_VERB_FORM`; **Function** `verb_form_kinds` / `verb_form_stem_kinds` — the matches found by verb form when the word itself reaches nothing (`FriedmanMatch.kind`), beside its own matches `FriedmanLookup.suggestions`; kinds from `FRIEDMAN_VERB_FORM_KINDS` (default A,B,D; set empty: off), the stem's paragraph for `FRIEDMAN_VERB_FORM_STEM_KINDS` (default A,B,D); their entries leave the quotes (PR 3, 2026-11-11)

- **Function** `friedman_enabled` (Line 76) — The switch, read live; OFF unless set, because the sidecar is a candidate.
- **Function** `default_sidecar_path` (Line 81) — Where the sidecar lives: the env var, the user's data folder, then the repository.
- **Function** `lookup_key` (Line 94) — The normalizer's key, after the harakat a PDF stores as presentation forms are dropped.
- **Function** `_short_remainder` (Line 113) — A two-letter candidate is a key when only proclitics were peeled off the word; after a
- **Function** `_is_function_word` (Line 137) — True when some key of a typed word is a function word, or a preposition with a suffix.
- **Function** `_preposition_stems` (Line 142) — The preposition a pronoun suffix was added to (בהא -> ב, עליך -> עלי), whatever its length.
- **Function** `word_keys` (Line 147) — The keys one printed or typed word answers to: its own key first, then its clitic
- **Function** `head_scope_text` (Line 176) — The words of a head the expression search runs over, in this order: the head without its
- **Function** `scope_keys` (Line 183) — (position, key, peeled) for every key of every printed word of a quotation or a head:
- **Function** `ordered_match` (Line 197) — The first ordered match of ``query`` in ``tokens`` with at most ``gap`` printed words
- **Class** `FriedmanQuotation` (Line 237)
- **Class** `FriedmanUnit` (Line 246)
- **Class** `FriedmanMatch` (Line 266)
- **Class** `FriedmanLookup` (Line 276)
    - Property `found` (Line 286)
- **Function** `empty_lookup` (Line 290)
- **Class** `FriedmanComponent` (Line 296) — One typed word of an expression and the printed word that carried it in one place.
- **Class** `FriedmanPlace` (Line 306) — One quotation or one head of a unit holding the whole expression.
    - Property `span` (Line 316)
    - Property `contiguous` (Line 320)
- **Class** `FriedmanExpressionHit` (Line 325)
- **Class** `FriedmanExpression` (Line 333)
    - Property `word` (Line 344) — The text, under the name the panel's head reads for every dictionary's answer.
    - Property `found` (Line 349)
- **Function** `empty_expression` (Line 357)
- **Function** `clamp_gap` (Line 362) — A gap a reader may ask for: an integer in 0..MAX_GAP, the default for anything else.
- **Function** `_validate` (Line 371) — '' and the meta when the open file is one this reader serves; else the reason.
- **Class** `FriedmanService` (Line 397) — Read-only access to the Friedman sidecar. See the module docstring.
    - Method `__init__` (Line 400)
    - Property `db_path` (Line 441)
    - Method `is_ready` (Line 444)
    - Method `is_available` (Line 447) — Ready AND switched on. The only question a surface asks.
    - Method `meta` (Line 451)
    - Property `status` (Line 455)
    - Property `credit_he` (Line 459)
    - Method `close` (Line 462)
    - Method `lookup` (Line 473) — What the dictionary has for one clicked or typed word. Never raises.
    - Method `unit` (Line 488) — One unit by id, with its quotations; None when unknown or unavailable.
    - Method `expression` (Line 501) — The units holding the typed words in order inside one quotation or one head, with at
    - Method `_expression` (Line 523)
    - Method `_place` (Line 589)
    - Method `_lookup` (Line 613)
    - Method `_match` (Line 646)
    - Method `_unit` (Line 660)
- **Function** `get_friedman_service` (Line 687) — The default service, created on first use (per-thread connections by default).
- **Function** `reset_friedman_service` (Line 696) — Forget the default service (after the sidecar file is replaced).

## web/components/expression_panel.py

What the dictionaries' expression searches draw alike (2026-11-08): Friedman's tab and Blau's call these.

- **Function** `render_match_details` — the hedged label over a match (possible spelling, grammatical analysis, root from another dictionary); no tooltip explaining how it was reached (removed 2026-11-16)

- **Constant** `GAP_CLASS` / `HIT_MARK_CLASS` / `PLACE_CLASS` / `COMPONENTS_CLASS` — styled under `.gs-blau` in web/static/common.css; friedman_panel keeps the same literals
- **Constant** `NOTHING_TOGETHER` / `GAP_LABEL` / `MATCHED_LABEL` / `MORE_PLACES` — the shared strings (owner-approved, 2026-11-08)
- **Function** `render_marked` — the printed words with the matched ones marked (escaped; the marks are the only HTML)
- **Function** `render_gap` — the gap control; a change runs the search again through `on_gap(gap, text)`
- **Function** `render_components` — which printed word carried which typed word, when a clitic alternative did
- **Function** `render_context`; **Constant** `CONTEXT_CLASS` / `CONTEXT_LABEL` — one expression a clicked word makes with the words beside it, at the top of a tab (`BlauLookup.context`, `FriedmanLookup.context`); the panel opens on the dictionary whose answer comes closest to the word (`blau_panel.closeness`, `CLOSE_*`, `pick_tab(close=)`: such an expression, the word itself, such an expression only quotations hold (`CLOSE_QUOTED`), its base form, a guessed root, quotations only) (2026-11-12)
- **Function** `render_automatic_note`; **Constant** `AUTOMATIC_NOTE` / `AUTOMATIC_NOTE_CLASS` — the line every dictionary tab opens with (Blau's, Friedman's, Lane's): the lookup is automatic

## web/components/stem_buttons.py

What Blau's and Friedman's tabs draw alike for a root's verb stems (2026-11-11).

- **Constant** `STEMS_CLASS` / `STEM_CLASS` / `CHOSEN_CLASS` / `NOT_LISTED_CLASS` — styled under `.gs-blau`; `STEMS_LABEL` / `STEM_TITLE` reuse "verb stem" / "binyan"; `NOT_LISTED`
- **Function** `render_stems` — the stems as buttons; a press reports `(tab, "root stem")` to `on_stem`, the chosen one goes back to the root
- **Function** `render_not_listed` — the line above a root's cards when the typed stem is not listed under it
- **Function** `render_suggestions`; **Constant** `SUGGESTIONS_CLASS` / `SUGGESTION_CLASS` / `SUGGESTIONS_LABEL` ("Other possible roots") — the other roots a word's verb forms give, as chips at the top of a tab; a press reports `(tab, "root stem")`; with `word` and `chosen`, the chip shown now is marked and the word comes first to go back (pressing the marked chip goes back too)
- **Function** `blau_panel.keep_chips`; **Constant** `blau_panel.SUGGEST_HOW` — the page's memory of a word's chips: a chip or stem press keeps them on the new answers, any other lookup replaces them (`web/components/dictionary_lookup.py` `_blau_chips`, `_choose_suggestion`; `render_lookup(on_suggest=, chips=)`) (2026-11-11)

## web/components/friedman_panel.py

- **Constant** `QUOTATIONS_SHOWN` / `CHILDREN_SHOWN`; **Function** `_render_beyond` — a unit's first quotations, a sub-entry's first, the first sub-entries and stem paragraphs (none for a chosen stem that is the entry's own paragraph); the rest behind "Show N more …" (`show_more.render_more`); "on the page" only beyond `MAX_QUOTATIONS` / `MAX_CHILDREN` (2026-11-11)
- **Function** `_attr` (Line 86)
- **Function** `_rtl` (Line 90)
- **Function** `_render_marked` (Line 94) — The printed words, the matched ones marked (the text escaped; the marks are the only HTML).
- **Function** `_head_label` (Line 102) — The head as the book prints it: in braces when the book lists the entry only to reject it.
- **Function** `_render_head` (Line 107)
- **Function** `_render_quotation` (Line 123)
- **Function** `_render_child` (Line 135)
- **Function** `_render_match` (Line 146)
- **Function** `_render_credit` (Line 172) — The author's credit line verbatim (the source asks for it), linked to the host page.
- **Function** `render_friedman_empty` (Line 178) — Friedman's tab when the dictionary has nothing for ``word`` (or no word was typed yet).
- **Function** `_render_gap` (Line 187) — The printed words allowed between two of the expression's words; a change runs the
- **Function** `_render_place` (Line 200) — One quotation (its words, the matched ones marked, its translation and locator) or the
- **Function** `_render_hit` (Line 222)
- **Function** `render_friedman_expression_empty` (Line 238) — Friedman's tab when the words were not found together: the gap control stays, so the
- **Function** `render_friedman_expression` (Line 250) — Draw an expression search's answer into the current container. Returns False, drawing
- **Function** `render_friedman` (Line 273) — Draw ``result`` into the current container. Returns False, drawing nothing, when there is

## desktop/editions_index.py

- **Class** `EditionsInputs` (Line 75) — The files a generation is built from.
    - Method `missing` (Line 82) — The inputs that are not there (an empty file counts as missing: a placeholder).
- **Function** `installed_inputs` (Line 94) — The sidecars the app reads (each service's own lookup: the user's data folder first,
- **Function** `staged_dir` (Line 107)
- **Class** `FingerprintCache` (Line 111) — ``file_fingerprint`` that does not read a file again while its size and modification
    - Method `__call__` (Line 128)
    - Method `save` (Line 145)
- **Function** `inputs_cache_path` (Line 158)
- **Function** `generation_changes` (Line 162) — What changed since the generation at *gen_dir* was built (``changed_inputs``; empty:
- **Function** `remove_dir` (Line 174) — Delete *path* if it is there; False when some of it could not be deleted (Windows
- **Class** `EditionsIndexWorker` (Line 191) — One pass of the lifecycle (module docstring): *task* ``'check'`` or ``'promote'``.
    - Method `request_stop` (Line 213) — Stop a check's build at its next document (BuildCancelled). A promotion is a few
    - Method `should_stop` (Line 218)
    - Method `run` (Line 221)
    - Method `_check` (Line 232)
    - Method `_promote` (Line 305)
    - Method `_opened` (Line 327)
- **Class** `EditionsIndex` (Line 336) — The desktop's editions index lifecycle (module docstring), on the UI thread.
    - Method `live_dir` (Line 373)
    - Method `busy` (Line 376) — A pass is running (the main index's install waits for it).
    - Method `check` (Line 380) — Start a check pass, or one more after the running pass or the waiting promotion.
    - Property `_suspended` (Line 394)
    - Method `suspend` (Line 397) — Something is about to replace an input, *reason*: a main-index rebuild (its new
    - Method `resume` (Line 419) — What *reason* named has ended: once nothing else is waited for, the generation
    - Method `_retire_when_idle` (Line 430) — Close the engine's editions child once nothing reads the index (a search reading
    - Method `close` (Line 451) — At exit: stop the running pass; install nothing more.
    - Method `_start` (Line 461)
    - Method `_on_finished` (Line 479)
    - Method `_promote_later` (Line 533) — Try a promotion that failed again (PROMOTE_LATER_MS on), unless something else
    - Method `_promote_when_idle` (Line 544) — Promote the built generation once nothing reads the index; a second at a time.

## shared/edition_target.py

- **Function** `source_version` (Line 26) — A chooser source's version (``fgp:<id>`` / ``pgp:<id>``), the edition records' key.
- **Function** `keep_target` (Line 46) — The page's sources after its filter, with the linked edition kept when the filter left
- **Function** `resolve_mark` (Line 59) — ``{'stale': bool, 'mark': str or None, 'occurrence': int}``: the edition's own characters
- **Function** `occurrence_at` (Line 96) — Where the *occurrence*-th stretch equal to *mark* lies in *text* (the first one when the
- **Function** `target_of` (Line 113) — The edition a search result opens on: ``{'version', 'span', 'fp', 'sys_id', 'located'}``

## desktop/edition_view.py

- **Function** `editions_resolver` (Line 37) — The process's EditionResolver (the sidecars' paths, found once).
- **Class** `EditionTarget` (Line 46) — The edition one opened result names, and what its folio shows of it.
    - Method `from_row` (Line 63)
    - Method `owns` (Line 67) — Is *key* (a folio: sys_id, volume, page) the one this hit arrived for? The first
    - Method `keep_version` (Line 74) — The version the page's sources must keep (PGPSourceWorker ``keep_version``), on the
    - Method `resolve` (Line 79) — Find the match in the edition's own text (once): a sidecar read and an index lookup.
    - Method `choose` (Line 93) — On the folio this hit owns, choose its edition in the version chooser *combo*
    - Method `marked` (Line 112) — *text* with the match marked (``*...*``, one stretch per line: the viewers lay the
    - Method `notice` (Line 127) — What the reader should be told about this hit (in English, translated where shown),

## web/components/catalog_found.py

- **Function** `found_records_html` — a catalogue search's matching records of one manuscript as HTML: each under its source line ("FJMS Catalog · Note"), whole, the search's words in `mark.highlight-match`, every text escaped (2026-11-18)
- **Function** `render_found_panel` — the "Found in the catalogue records" panel; Quick View draws it first, Browse under its header
- **Function** `found_for_result` / `found_for_browse` — the panel's records for a result row (the search it carries) or for Browse's `cq` / `cnear` / `ctr` address, where `catalog_available()`
- **Function** `browse_params` — the Browse address part that carries a catalogue result's search (search_results.py `_browse_match_params`)

## web/components/results_trail.py

- Browse opened from a search result: the thin bar to that search's other results (2026-11-26)
- **Function** `keep_trail` / `get_trail` — a search's result list kept in memory for one browser (session code), bounded in number, size and age; the search page keeps it (`search_results.py::keep_results_trail`)
- **Function** `trail_params` — the `trail=` / `r=` part each card's Browse link carries
- **Function** `browse_results_bar` / `place_results_bar` — the bar: close, previous / next result, the count opening a scrolling list (`list_html`) with "Back to the search results"

## web/components/plain_record_link.py

- Browse's one visible link to the manuscript's plain record (`/manuscript/<sys_id>`): small (11px) in the green card's top corner, out of the card's rows, so the title and the controls keep their room (AI traffic PR 3a, 2026-11-27). `WORDS` and `TIP` are English in both interfaces (`lang="en"`; 2026-11-28). Tests: `tests/render_smoke/test_browse_plain_record_link_render_smoke.py`
- **Function** `plain_record_link(sys_id)` — the corner link, a wider screen's (`browse-wide-only`); rebuilt with the card on every navigation (`update_content`), so it names the manuscript shown
- **Function** `record_href(sys_id)` — the address, or None when `browse_head.record_may_exist` says the record page would answer "No such manuscript"; also the phone's ⋮ entry (`browse.py::_header_more_menu`)

## web/components/new_mark.py

- **Function** `is_new` / `mark_used` — whether this reader has not used a feature yet, kept per reader (`ui.catalog_search_used`, `ui.title_fuzzy_used`; `/reset-hints` forgets them) (2026-11-18)
- **Function** `option_slot` — the mode list's option slot that highlights the Catalog item while it reads "New! Catalog (%)", leaves the Regex item out of the menu (`hidden`) and draws smaller lines under an item (`captions`, split at a line break: Advanced's, the modes it took the place of). The one-time "New" on /search: the mode list and its Catalog item until the first Catalog search, the Fuzzy search switch ("New! Fuzzy search") in Title mode until it is first used (search.py `_retire_catalog_new`, `_show_near_switch_new`); the desktop's is `GenizahGUI._update_new_feature_marks`
## desktop/search_sources.py

- The Search tab's Transcriptions choice (editions plan D1, translations plan), moved out of `genizah_app.py` (2026-11-29, `tests/test_size_ratchet.py`). `GenizahGUI`'s methods of these names are these functions (`_refresh_sources_combo = search_sources.refresh_sources_combo`), the window first. Tests: `tests/test_desktop_editions_ui.py`, `tests/test_desktop_layout_suggestion.py`
- **Constant** `SOURCE_CHOICES` / **Function** `visible_source_choices`, `sources_combo_tooltip` — the combo's rows and tooltip; the two translation rows only while the scholarly transcriptions' index holds them
- **Function** `refresh_sources_combo`, `update_sources_visibility`, `update_sources_narrowed_style`, `search_sources`, `restore_sources_choice` — the combo kept current, framed while not on All, and the choice a run reads
- **Function** `offer_narrowed_sources`, `with_narrowed_sources_prefix`, `take_sources_link` — a narrowed choice that found nothing offers the other choices as links

## desktop/empty_search_offers.py

The Search tab's offers after a text search that found nothing (2026-12-09, v12.0.0; the desktop's side of `shared/empty_search_offers.py`): links on the line in the empty results box (`layout_suggestion_label`), under "Did you mean <Hebrew>?" and after the other Transcriptions choices. Wired into `GenizahGUI` by `_offer_layout_suggestion` (`begin`), `_show_layout_suggestion` (`render`), `_take_layout_suggestion` (`take`, hrefs `offer:<target>`) and the alias `_on_catalog_counted`. An English query is searched as typed (the question "the catalogue records or the translations?" is gone, as on the website). Tests: `tests/test_desktop_empty_search_offers.py`, `tests/test_desktop_layout_suggestion.py`.

- **Function** `begin` — the run's offers (`offer_order`, with `_catalog_offered` and `passage_lifecycle.passage_available()`), shown at once; the catalogue counted off the UI thread (`count_catalog`, `CatalogCountWorker`, moved here from `GenizahGUI._offer_catalog_count`).
- **Function** `on_catalog_counted` — the count onto the catalogue's link (shown only when it is above 0), unless another search started or the line was cleared.
- **Function** `render` / `offers_html` / `offer_text` — the line's HTML: "Did you mean", then "Search again in:" and the links (Advanced as `Advanced: #<first word>`, the catalogue with its count, Parallels Search as a sentence).
- **Function** `set_target` — the one place an offer sets the Search tab's mode (by `MODE_VALUES`).
- **Function** `take` — a link clicked: the same query again through `set_target` and `shared/empty_search_offers.py::rerun_box_text` (Advanced with `#` before the first word), or `open_parallels`: the Parallels Search text filled in, letter-level search chosen, nothing run.

## desktop/result_filters.py

- The "Matched in" result filter and the Printed filter's counts (2026-11-29), moved out of `genizah_app.py` the same way. Tests: `tests/test_desktop_matched_in_filter.py`, `tests/test_exclusion_surfaces.py`
- **Function** `add_matched_in_filter`, `restore_matched_in_choice`, `on_matched_in_changed`, `update_matched_in_visibility`, `matched_in_counts`, `refresh_matched_in_counts`, `matched_in_status_note` — the combo, shown only over results that offer it, with each kind's count
- **Function** `printed_filter_counts`, `printed_filter_message` — the Printed filter's toast and its count, left off until PrintedBadgeWorker has answered

## desktop/data_update.py

- The research-data update (2026-12-05), out of `genizah_app.py` and `desktop/gui_threads.py`; since 2026-12-06 it reads only the signed update list (`shared/data_manifest.py`) and is driven by the startup offer and the Data Manager alike. Tests: `tests/test_data_update.py` (fake HTTP: truncated, cut mid-stream, wrong hash, wrong size, not a database, damaged, locked; the signed list check, its failures and its floor; the run's summary for mixed outcomes; Cancel), `tests/test_data_download_parts.py` (parts, zstd, a damaged or short stream, retryable failures, a file this build's reader refuses, the installed version recorded), `tests/test_update_check_thread_lifetime_qt.py` (the threads' lifetimes), `tests/test_desktop_index_rebuild_progress.py` (the editions index suspended and resumed once)
- **Constant** `SIDECARS` — `{name: Sidecar(subdir, module, getter, reset)}` for `pgp.db`, `fjms_enrichment.db`, `nli_crossref.db`, `fgp_transcriptions.db` (GS-201): each checked against its service's `_SIDECAR_DIR` / `_SIDECAR_FILENAME`. The other listed databases come from `shared/data_catalog.py::SPECS` (`local_version`, `inspect_installed` and `release_sidecar_handles` fall back to it)
- **Function** `check_manifest(get, versions, release_url, state_file, keys, revoked, shipped_floor, absent)` → `ManifestCheck(status, updates, detail, manifest, sequence)`, status `updates` / `none` / `rate_limited` / `failed` / `unavailable` / `unverified`; only versions newer than the installed one (`version_allows`), and only for a database whose file is there (`absent` defaults to `shared/data_catalog.py::missing`: the first-run box, the Data Manager and the "Install …" buttons offer a missing one, not every start); a file there with no readable version (none of its own, damaged, another schema) is offered as "installed (version unknown)". `log_manifest_check` logs each as such, never a failure as "up to date". `release_url()` reads `GENIZAH_DATA_RELEASE_URL` (hand tests, this repository only). `parse_version` / `is_newer` / `version_allows` are `shared/data_manifest.py`'s, also used by `UpdateCheckerThread`
- **Class** `SidecarUpdateThread` — the list check off the UI thread; `update_available(list)` only with updates, `checked(ManifestCheck)` always
- **Function** `fetch_verified(item, tmp_path, get, progress, stage, cancelled)` — with no `get`, through `shared/data_http.py` (the system's certificate store); streams the parts in order to `<target>.tmp` (each against Content-Length, its size and SHA-256), zstd-decompressed when the list says so (a stream that does not decompress or ends early, or grows past the listed size, fails); the result's size and SHA-256, SQLite header, `PRAGMA quick_check`, this build's reader (`check_reader`: catalogue text, shelf tree) and the file's own version; raises `UpdateError` (a reason; `retryable` for the network, the disk, a file in use; `room_folder` for not enough disk space, which `SidecarDownloadThread` copies to `UpdateItem.room_folder`) or `DownloadCancelled`, the `.tmp` removed either way. `install_verified(tmp, target)` — one `os.replace`; a locked target is left as it was
- **Class** `SidecarDownloadThread(item, tmp_path)` — `progress_signal(done, total)`, `stage_signal`, `finished_signal(outcome, tmp path or reason, name)`; installing is the run's
- **Function** `release_sidecar_handles(on_reset)` — closes every mapped service and every other listed one with a reset, `shared/metadata_manager.py::reset_sidecar_services` (GS-89) and the window's cache (`reset_catalog_filter_sets`)
- **Class** `UpdateItem` — two states kept apart: the attempt's (`state`: queued / downloading / verifying / replaced / failed / cancelled, with `reason`, `retryable`, `done` / `total`) and the file on disk (`on_disk`: an **`InstalledFile`** — `present`, `version`, `source` bundled / downloaded, `path`, `opens`, `checked`), read by **`inspect_installed(name, data_dir)`** before the run and after it. `parts`, `compression` and `sequence` come from the signed list. A failed or cancelled attempt leaves `on_disk` unchanged and its line says "Not updated; version X stays in use" or "Not installed" (`disk_line`)
- **Class** `DataUpdateRun(parent, updates, data_dir, editions, on_reset, inspect, state_file)` — the queue and each `UpdateItem`; `start()` releases the services and suspends the editions index once, waits for its running pass, downloads one file at a time, releases again right before each install, records each installed version in the state file (the next floor), and `_end()` releases and resumes once whatever the outcome, notes a file the app still does not read, logs and shows the summary. `item_changed(item)` for the Data Manager's rows. `cancel()` (the dialog's Cancel, Escape or X; a download still running `CANCEL_GRACE_MS` (2 s) later -- a read waiting on a silent connection, which only the 60 s read timeout ends -- is given up by `_end_without_waiting`: the run ends as cancelled, the thread is kept and removes its `.tmp` when it ends, and a new run of that file waits while the `.tmp` is in `_FINISHING`), `shutdown()` (window closing: thread kept, nothing shown); both detach the thread through `_detach`
- An offline data pack (2026-12-06): `DataUpdateRun(from_file=True)` with a `thread_factory` whose threads read the pack (`shared/offline_pack.py::Pack.get`): the same checks; `current_text(item, n, total, from_file)` says "Installing {name} from the file (n of total)..."; a `PackReadError` (a CRC mismatch, a drive taken out) is "The file could not be read: ...", not a network sentence
- **Class** `DataUpdateDialog` — window-modal: current file, bar and MB, each file's state, Cancel → Close with the summary. **Function** `summarize(items)` → `(headline, lines)`; `offer_data_update(parent, updates, previous, editions, on_reset)` asks first (Yes / No / Open Data Manager) and leaves a running run alone

## desktop/data_manager.py

- Not enough disk space (2026-12-08, data location d2b; board 9): when a database of the window's run failed for want of room (`UpdateItem.room_folder`), `_offer_move(items)` shows `move_line` (`data_move_ask.offer_text`) and `btn_move_data` ("Move the data to another drive...") under the summary, while `data_move_ask.can_offer(folder)`; `move_data()` runs `data_move_ask.ask` with `restart_program(self, main_win)`. A new run hides them. Tests: `tests/test_data_manager_qt.py`
- The Data Manager (2026-12-06): every database and index the app can use, one row each (`shared/data_catalog.py::SPECS`) with what it gives, the installed version, the source (bundled / downloaded / built here / missing), the size, a status word and the valid actions. Opened from Settings → Data ("Manage data...", `desktop/settings_dialogs.py`) and the update offer's "Open Data Manager". Tests: `tests/test_data_manager_qt.py`
- **Class** `InspectThread(data_dir, deep, index_dir)` — every artifact's state off the UI thread (cheap checks; `deep` names one for a full quick_check). **Class** `ListThread` / **function** `read_list(data_dir, ...)` → `ListResult(status, offers, detail, sequence, problems)` from the verified list
- **Class** `DataManagerDialog(main_win, data_dir)` — its construction starts nothing; `start_inspection`, `start_list(fresh)` ("Check for updates" reads anew; opening may take a read of the last ten minutes); `install(names)` (the databases in one `start_run`, the index through `start_index_download`; **signal** `install_ended(list)` names what had no file before and is installed when both have ended); `act(name, action)`: *Download* / *Update* / *Repair* (a `DataUpdateRun` without its own dialog, held as the window's `_data_update` so closing the app stops it), *Remove* (only a downloaded copy; the confirmation names both versions; the installed record is forgotten), *Check*, *Build from Transcriptions.txt* (`run_indexing`). `overlay(row, item)` shows the attempt's state (queued, downloading with its percent, verifying, cancelled, failed or retryable). `banner_text` says why a list that cannot be used offers nothing (a build with no key pinned: says so, without asking GitHub). Columns fit their contents and `widen_to_contents()` widens the window to them, up to the screen. *From a folder or zip file...* (`install_from_file(pick)`, below the table): `desktop/offline_pack.py`; its run overlays the rows (`overlay(row, item, from_file)`: "Installing from the file...") and the files are inspected again when it has ended
- **Function** `open_data_manager(main_win, focus, over, list_result)` — one window per main window, inspected and the list read anew, or shown from `list_result` (the first-run box's read) without a second read; `install_hint(parent, name)` — "<label> data is not installed": opens the manager at its row; `window_on_reset(main_win)` — the window module's `reset_catalog_filter_sets`, found without importing `genizah_app` again
- **Function** `confirm_replace_index(parent, disk)` (2026-12-07) — before a download replaces the search index: when it was built on this computer, a warning (`shared/data_catalog.py::replacing_built_index`; it may hold the V0.7 pages the downloaded index lacks) with *Keep the one built here* the default; used by the row's *Repair* and by a ticked repair in `desktop/offline_pack.py::PackDialog.start_install` (declined: the row is unticked). Tests: `tests/test_data_manager_qt.py`, `tests/test_offline_pack.py`
- The letter-level index's row (2026-12-07): *Download* / *Update* / *Repair* start `desktop/passage_download.py::start_passage_download` (`start_passage_download`), *Build from Transcriptions.txt* the window's `run_passage_index_build`; while its download or a local build runs (`passage_busy`) the row waits, and it follows the download's progress like the index's (`_follow_passage_download`, `_download_of`; the install stage reads "Putting it in place") with *Cancel download*. `install(names)` and *Update all* take it too. Tests: `tests/test_data_manager_qt.py`
- The search index's row: *Download* / *Update* / *Repair* start `desktop/index_download.py::start_index_download` (disabled while a download or a local build runs, `index_busy`); *Cancel download* while one runs. *Update all* sends the databases to one run and the index to its own download. **Functions** `missing(name)` (`shared/data_catalog.py::missing`), `hint_if_missing(parent, name)`, `shelf_button_shown(offered)`: Pick from the shelf shows when its tree is switched on but missing, and the click offers to install it (`GenizahGUI._on_shelf_tree_opened`, `open_shelf_picker`); `settings_state(name)` → `(installed, version)`; `settings_summary(data_dir, index_dir)` → the Settings "Research data" box's lines (the index with its version, the recommended databases as "N of M installed", each optional one), file checks only; Settings → Data has Research data with "Manage data..." and the image cache, and Settings → Indexes the indexes built on this computer (each with what it is for, "Build / Rebuild"), since the six tabs (2026-12-08). `source_label(source)`: a copy in the program's folder reads "from an earlier version of the app" in the installed app, "in the program folder" from source

## desktop/first_run_data.py

- The first run of an installation without research data (2026-12-06; one window from the choice to the restart, 2026-12-07). **Function** `offer_setup(win)` (through `index_download.offer_index_setup`, at startup): file checks only (`missing_now`: the index, the recommended databases); nothing missing, nothing shown; no index: `mark_no_index`, and on a new installation (What's New never dismissed) `on_whats_new_dismissed` so its bar does not show as well; only databases missing and "Do not ask again" ticked before (`data_setup_declined`): nothing shown. Before the window, pack files beside the program (`shared/offline_pack.py::beside_packs`, `{app}\\data-packs`) are installed (`offline_pack.install_beside`; answer `PACKS`); until the place was chosen once (`LOCATION_CONFIRMED_KEY`) and while the data can be moved, `ask_pack_place(win, run_place)` asks first in a `PackPlaceDialog` (the "Kept in:" row from `build_kept_row`; Install here → `INSTALL`, recorded; Change... → `ask_move`, answer `MOVE`; Later or closing → `LATER`, nothing installed and no first-run window) (d3b, 2026-12-08). **Class** `FirstRunDialog` — modal while choosing; its height is its content's at its width, and its least width the widest row's (never under `MIN_WIDTH`, 640), fitted after each change and when shown (`_fit_later`, `_fit_height`; the layout sets no minimum of its own); reads the list in a `data_manager.ListThread`; one panel (2026-12-07; there were two ways): **Indexes** (`index_names`: the missing search index, ticked; the MiDRASH transcriptions file, unticked, with `corpus_caption` under it: not needed while every index is downloaded, highlighted as recommended while one is left out (`left_out`), which is then built here (`builds`, `building`) from it or from a copy already here (`data_manager.corpus_available`); `build_note`) and **Research data** (`_databases_row`: the missing recommended databases under `db_group`, partly ticked when some are, with "choose one by one" (`db_link`, `toggle_databases`) for their own tickboxes in `db_children`; the optional ones unticked); its `line` (`size_line`) gives its download and its size on disk (with the built index for `WAY_BUILD`); Download (N GB) follows the ticks and is off when nothing is ticked or `disk_problem`; "No internet on this computer?" (`open_offline`, `close_offline`, `_offline_page`: three steps with `PACKS_URL` and a tip; "Choose the folder..." / "Choose a zip file..." through `PICK_FOLDER` / `PICK_FILES` to `INSTALL_FROM_FILE`; Back); with nothing to download and an index left out, the button is "Build from Transcriptions.txt" (`answer` → `build_here`); English | עברית (`choose_language` → answer `LANGUAGE` → `change_language`: save, restart); a list that cannot be used: the manager's banner words, the offline pack's place, Build from Transcriptions.txt, Try again. `act(win, box)`: Download → `start_download`: a `FirstRunInstall` and the same window again, not modal (`follow`: one bar, the bytes, `time_left_text`, each line's state; Hide; Cancel download), then `show_finished` (`finished_texts`: installed / failures with reasons / cancelled / the index being built; Restart now / Restart later when a database that was missing went in). **Class** `FirstRunInstall(win, list_result, names, data_dir, clock)` — one `data_update.DataUpdateRun` (held as the window's `_data_update`) and `index_download.start_index_download`; `total`, `done_bytes`, `time_left` (the rate over the last minute, once five seconds are there), `parts()`; **signals** `changed`, `ended`. Tests: `tests/test_first_run_data_qt.py`
- Where the data is kept, in the first-run window (data location d3, 2026-12-08): under the choice, `kept_row` (built by `build_kept_row(dialog, can_move)`, which `PackPlaceDialog` shares; "Kept in:", `kept_label`; `kept_folder`, the data's folder `data_location.root()`, read-only and left to right; `kept_free`, its drive's free space from `data_location_pick.system().free_bytes`; `btn_change`, "Change...", shown while `can_move_data()` (`data_move_ask.can_ask()`), read once as `_can_move`). `change_location()` (Change..., or `btn_elsewhere` "Keep it on another drive..." beside the red line when `disk_problem` and `_can_move`) runs `ask_move(dialog)` → `data_move_ask.ask`; its restart sets the answer `MOVE` and calls `restart_program(self, win)`, so the window closes and `act` starts nothing. `disk_problem` names the drive ("Not enough disk space on drive C: ...", `drive_letter(folder)`) where the folder has a letter. `act` sets `LOCATION_CONFIRMED_KEY` (`data_location_confirmed`) for Download, Build from Transcriptions.txt and files brought (not Later, not `MOVE`). Tests: `tests/test_first_run_data_qt.py`
- The letter-level index in the first-run window (2026-12-07): `LETTER_NAME`; offered ticked when missing (`offered_items` reads its folder; an entry of another layout is not offered), labelled "Letter-level search index" with `LETTER_CAPTION` under it; `corpus_caption(left_out, shown, ticked)` names which index is built (one, the other, both) or that both are downloaded. Left out with the transcriptions coming, it is built here (`builds`, `building_letter`, `build_letter_level(win)`: at once, or after the search index's build through `GenizahGUI._after_index_build`, run by `_end_index_build`, cleared on a cancel); `finished_texts(..., letter)`. Downloaded, `FirstRunInstall` starts `passage_download.start_passage_download` beside the index's download (its line, `_letter_ended`, the install stage "Putting it in place"). It never opens the window alone (`missing_now`). Tests: `tests/test_first_run_data_qt.py`

## desktop/offline_pack.py

- Not enough room to unpack (2026-12-08, data location d2b; board 9): a look refused with `UNPACK_SPACE` shows `move_line` and `btn_move_data` under the refusal (`PackDialog._offer_move(scratch)`, while `data_move_ask.can_offer`); `move_data()` runs `data_move_ask.ask`. Tests: `tests/test_offline_pack.py`
- Installing from an offline data pack (2026-12-06, the installer without research data, decision 0013). **Function** `install_from_file(win, parent, pick, data_dir, index_dir)` — "From a folder or zip file..." (the Data Manager's button, the first-run box's): `pick_files` (`getOpenFileNames`: pack zips, or a `data-manifest-*.signed.json` whose folder holds the assets), then a `PackDialog`. **Class** `PackDialog(win, paths, parent, auto, data_dir, index_dir, ask_restart)` — reads the files in a `LookThread` (`shared/offline_pack.py::look`; `look_now` on the caller's thread for tests); a refusal in the online words (`data_manager.banner_text`) or the pack's own (`message`); a row per artifact the list names (`row_text`: complete in these files: install / update / install again (repair), incomplete: part N is in another file (the file README names), not for this version, the installed version is newer, not in these files), complete ones ticked except a repair; Install → `PackInstall`; each row's state while it installs (`state_text`) and a summary; `auto` (the first start) installs at once and closes when all of it went in; **signals** `run_created(run)` (the Data Manager overlays its rows), `install_ended(list)`. **Class** `PackInstall(win, pack, rows, data_dir, index_dir)` — writes the pack's floor (`Pack.accept`), then one `DataUpdateRun(thread_factory=..., from_file=True, dialog=False)` and one `IndexDownload(thread_factory=..., from_file=True)`, each thread reading the pack (`Pack.get`); `states`, `reasons`, `progress`, `current`; **signal** `ended(list)` (missing before, installed now) → the restart question (`first_run_data.after_install`). **Function** `install_beside(win, paths, data_dir, index_dir, run_box)` → `Beside(ok, installed, removed, reason)`: the first start's install; after a full install `remove_beside` deletes the copied files where Windows allows it. Tests: `tests/test_offline_pack.py`, `tests/test_data_manager_qt.py` The chosen folder or zip becomes its pack files first (`shared/offline_pack.py::expand`: a folder's pack files, one level down too; a zip that holds them is unpacked into `UNPACK_DIRNAME` beside the data after a disk check, `UNPACK_SPACE`; `NO_PACK_FILES`), in `LookThread` (`look_chosen`, its `unpacking` signal); each window unpacks into a folder of its own (`own_unpack_dir`, under `unpack_dir`; one a crash left goes after `UNPACK_STALE_S`), and `PackDialog.done` removes only that one.

## desktop/data_wording.py

- What the Data Manager and the update window say, in the reader's language (2026-12-06): **Function** `ltr(text)` (a left-to-right isolate, U+2066 ... U+2069, in a Hebrew window only), `size_text(n)` (MB with the unit, isolated), `network_reason(e, started)` (a `requests` error as a short sentence; the exception is logged), `detail_text(detail)` (a row's detail from `shared/data_catalog.py`, translated). Tests: `tests/test_data_windows_hebrew.py`

## shared/data_catalog.py

- What the Data Manager lists (2026-12-06): **Constant** `SPECS` — `ArtifactSpec(name, label, powers, kind, subdir, version_tables, check, reset, optional, bundle_root, recommended)` for the search index and the eight databases the desktop reads (PGP, FJMS, visual similarity, NLI cross-reference, FGP transcriptions, catalogue text, shelf tree, title translations); not the dictionaries or the discovery data, which the desktop does not read, and never user data. Tests: `tests/test_data_catalog.py` (each place checked against its service)
- **Function** `inspect_artifact(spec, data_dir, bundle, state, deep, index_dir)` → `DiskState(status absent / installed / corrupt / incompatible, source, path, version, detail, size, bundled_exists, bundled_version, built_from)`; `check_sqlite_file(path, spec, deep)` (header, open, optional quick_check, this build's reader); `file_version`
- An index built on this computer (2026-12-07): `DiskState.built_from`, the corpus files its build record names (`shared/index_provenance.py`; None without one); its detail says when it holds the V0.7 transcriptions (`V07_CORPUS_NAME`, `AllGenizah_OLD.txt`). **Function** `replacing_built_index(disk)` → the warning before a download replaces it (`REPLACE_BUILT_V07` / `REPLACE_BUILT_UNKNOWN` / `REPLACE_BUILT_V08`; '' for a downloaded index): the published index has the V0.8 transcriptions only
- The letter-level index (2026-12-07): kind `PASSAGE` (`INDEX_KINDS` = the search index and it: folders with a download and a local build, never "missing" and never a database), `LETTER_LEVEL_NAME`; `passage_root(index_dir)` (`Config.PASSAGE_INDEX_DIR`); `inspect_artifact` reads `current/` (`_inspect_passage`: downloaded when its `index_source.json` says so, with its version; else built here; its size); `decide` treats it as the index and offers nothing from a list entry of another layout (`passage_offer_fits`). Not yet recommended: the first-run window lists it with its own row later
- **Function** `decide(spec, disk, offer, list_note, corpus_available)` → `Row(name, status, detail, actions)`; `remove_confirmation(spec, disk, tr, value, frozen)` (one of `REMOVE_TEMPLATES`, translated by `tr` before it is filled; what comes back is "the copy an earlier version of the app left" in the installed app, "the copy in the program folder" from source); `bundled_word(frozen)`, `frozen_build()`; `reset_services()`; `user_data_dir()`, `bundle_dir()`, `paths(spec, data_dir, bundle)`
- `recommended_specs(kind)`: what a new installation is offered ticked (the index and every database the installer carried, except visual similarity; not the corpus). `missing(name, data_dir)`: no downloaded copy and none in the program's folder (the corpus also counts beside the program, `Config.FILE_V8`); opens no file
- The corpus `Transcriptions.txt` (CC BY) is listed (`kind` file, `bundle_root` 'base': beside the program); `use_downloaded_corpus(path)` points `Config.FILE_V8` at a downloaded copy when none is beside the program; `write_corpus_attribution(path)` writes `CORPUS_ATTRIBUTION_NAME` (`ATTRIBUTION.txt`, the CC BY credit: `shared/export_utils.py::MIDRASH_CORPUS_ATTRIBUTION`, made by `midrash_attribution(what)` from the full citation and the licence) beside the installed copy (the run, after installing it); the Data Manager's Remove and the uninstaller remove it with the file. The list's corpus entry carries the same text (`scripts/build_data_manifest.py`), so the offline pack's README prints it whole; every data release's notes carry it (`scripts/data_release_client.py::release_notes`, written by `ensure_release` on creation and brought up to date when older) (`shared/config.py::DOWNLOADED_CORPUS` at start)

## shared/data_manifest.py

- Reading the signed update list (2026-12-06): **Function** `read_manifest(get, release_url, state_file, keys, revoked, shipped_floor, fresh)` → `ManifestResult(status verified / unavailable / rate_limited / failed / unverified, manifest, sequence, detail, key_id)`: the highest fully uploaded `data-manifest-<seq>.signed.json` (`select_generation`), one re-read of the asset list on a 404, signatures verified before the list is parsed, the name's sequence equal to the list's, the floor (`shared/data_state.py`). With no `get` the read goes through `shared/data_http.py` and the fetched envelope serves every reader for `MEMO_SECONDS` (10 min) per release URL, one reader at a time (a lock); `fresh` reads anew; each reader verifies the bytes again; a failed lookup is not kept; `forget_memo()`. `Offer.as_update(subdir, current, installed)`: "not installed" / "installed (version unknown)" (`NOT_INSTALLED`, `VERSION_UNKNOWN`). `parse_offer(name, entry, sequence, app_version)` → `Offer(name, kind, version, parts, compression, bytes, sha256, app, sequence, extra)` refuses unsafe entries (a link off the project, a part over `PART_LIMIT` = 1,900 MiB or without SHA-256, an app range that excludes this build); `offers(manifest, app_version, known, problems)`; `parse_version`, `is_newer`, `version_allows(offered, installed, repair)`, `app_fits`, `url_allowed`. Tests: `tests/test_data_catalog.py`, `tests/test_data_generations.py`
- **Function** `accept_envelope(envelope, seq, keys, revoked, state_file, shipped_floor, write_floor)` → `ManifestResult` (2026-12-06): the verification half of `read_manifest` (signatures by a pinned, non-revoked key, the format, the name's sequence, this computer's floor), shared with the offline data pack (`shared/offline_pack.py`), which checks the floor without writing it (`write_floor=False`, `data_state.check_sequence`)

## shared/offline_pack.py

- The offline data pack (2026-12-06, decision 0013): the signed envelope byte for byte, whole parts under their release asset names and a bilingual `README.txt` in store-only zips of at most `PACK_LIMIT` (2,000 MiB), `GenizahSearch-data-<seq>-<set>[-<k>of<n>].zip` (`pack_name`, `PACK_RE`; `SETS` index / letter-level / databases / visual / corpus, `set_of(spec)`; a letter-level entry of another layout is not for this app). **Function** `open_pack(paths)` → `Pack` (zips, or a folder with an envelope; one envelope in all, byte-identical, else `PackError` with a key to translate: `NOT_A_PACK`, `UNREADABLE`, `DIFFERENT_LISTS`, `NOTHING_CHOSEN`). **Class** `Pack` — `verify(keys, revoked, state_file, shipped_floor)` through `data_manifest.accept_envelope(write_floor=False)`; `accept(state_file)` writes the floor (Install); `presence()` → `{name: Presence}` (parts present / missing, the file README names for a missing one); `get(url)` → `PackResponse` (the member of the link's basename, only a part of the verified list; `PackReadError` for a missing member, a CRC mismatch, a read error). **Function** `rows(pack, disk, app_version)` → `Row(name, status, action, offer, detail, missing_part, holder, disk)` per artifact the list names: `COMPLETE` (with `action_for`: download / update / repair), `INCOMPLETE`, `NOT_FOR_APP`, `NEWER_INSTALLED`, `NOT_IN_FILES`; `look(paths, data_dir, index_dir, ...)` → `Look(ok, detail, status, error, pack, rows)`. `readme_text` / `readme_holders`, `write_zip` (sorted members, `ZIP_DATE`: byte-identical builds), `beside_dir` / `beside_packs` (`{app}\data-packs`, the checkout's root from source), `offline_tag(seq)`, `PACKS_URL`. No Qt. Tests: `tests/test_offline_pack.py`, `tests/test_build_offline_pack.py`

## shared/data_http.py

- The research data's HTTP (2026-12-06, the installer without research data): **Function** `get(url, **kw)` through this thread's `session()`, a `requests.Session` whose HTTPS adapter (`SystemTrustAdapter`, directly and through a proxy) carries a `truststore` context, so the downloads work behind an institution's TLS inspection; not process-wide. Without `truststore`, or when its context cannot be made, a plain session (logged once). Used by the list read, the database downloads and the index download only. Tests: `tests/test_data_http.py`

## shared/data_signing.py

- The signed envelope (2026-12-06): `make_envelope(manifest_bytes, signers)`, `verify_envelope(envelope_bytes, keys, revoked)` → `(manifest bytes, key id)` or `VerificationError` (no key pinned in this build, unknown or revoked key, a signature that does not verify, a damaged envelope); `envelope_name(seq)` / `envelope_sequence(name)`; key helpers `public_key_b64`, `load_public_key`, `private_key_pem`, `load_private_key_pem`. `pinned_keys(keys)` (the keys with a value; empty in a build with none pinned, which `shared/data_manifest.py::read_manifest` refuses at once). Ed25519 from `cryptography`. Tests: `tests/test_data_signing.py`

## shared/data_signing_keys.py

- The pinned public keys (`KEYS`: `gs-data-1`, the primary, and `gs-data-2`, the offline backup, pinned 2026-12-06; a build with none refuses every list), `REVOKED`, and `MIN_MANIFEST_SEQUENCE` (the floor with no saved state; 3 since 2026-12-07; raised at each release, checked against `tests/fixtures/data_manifest_latest.json`)

## shared/data_state.py

- What this computer has accepted (2026-12-06): `<data dir>/data_manager_state.json` with `max_sequence` and each installed artifact's version, SHA-256 and sequence. `load_state` (ok / missing / malformed, logged apart; a damaged file renamed aside), `write_state_durable` (temp, fsync, replace, folder fsync), `effective_floor`, `check_sequence` (refuses a lower sequence, writes nothing: an offline data pack being looked at), `accept_sequence` (refuses a lower sequence, saves a higher one before any download), `record_installed`, `forget_installed`, `installed_record`. Tests: `tests/test_data_state.py`
- The floor outside the data folder (2026-12-08): `<base>/update-floor.json` (`data_location.update_floor_path`), for the user's own data folder only (`base_floor_file(state_file)`, None for any other). `effective_floor(state, shipped, base)` is the highest of the three; `check_sequence` reads it (`load_base_floor`: 0 when missing, a damaged one logged), `accept_sequence` raises it with the data folder's (`raise_base_floor`, never lower), and `seed_base_floor()` copies the data folder's at the desktop's startup check (`desktop/data_update.py::SidecarUpdateThread.run`). So a data folder set up afresh or replaced never lowers the floor. Tests: `tests/test_data_state.py`, `tests/test_data_update.py`

## shared/data_location.py

- Every path under the program's per-user folder `%LOCALAPPDATA%\GenizahSearchPro` (2026-12-08); no other code reads `LOCALAPPDATA` or `APPDATA`, or joins that folder to `data`, `cache`, `Index` or `joins_data` (guard: `tests/test_data_location.py`). Stdlib only; `shared/config.py` imports it; the environment is read at each call. **Functions** `base_dir()`, `root()` (today always `base_dir()`), `index_dir()` (`Config._APPDATA_PATH`), `data_dir(without_localappdata=HOME | RELATIVE | NONE)` and `data_path(*parts, without_localappdata=...)`: with `LOCALAPPDATA` set all three modes give `<root>\data`; without it each caller keeps its old fallback (`HOME`: `~/GenizahSearchPro/data`, the Data Manager, `Config.DOWNLOADED_CORPUS`, the VS cache; `RELATIVE`: `GenizahSearchPro/data` from the working folder, the PGP, FJMS, NLI, FGP, VS and translation services; `NONE`: no downloaded copy, the Blau, Lane, Friedman, catalogue-text and shelf-tree services). `cache_dir(name)` (None without `LOCALAPPDATA`), `joins_dir()` (`shared/puzzle_service.py`'s per-user `joins_data`, else `%APPDATA%`, else `~/.genizahsearch`), `update_floor_path()`, `owned_entries(index_folder)` → `[Entry(name, source)]`: the four folders the program owns (`Index`, `data`, `cache\puzzle`, `joins_data`) that exist; nothing else under the base folder is the program's. Tests: `tests/test_data_location.py` (every caller's path with `LOCALAPPDATA` set, unset and empty)
- The pointer, the marker and the state (2026-12-08; only `genizah_app.py` run as the program enables the pointer, and nothing but the start gate writes one). **The pointer** `<base>\location.txt` (`Pointer(root, dataset_id, copy_id, unprotected)`; `read_pointer()` → `Pointer` / `None` / `PointerBroken(reason)`, never `None` for a file that is there; `write_pointer` through a flushed temporary file and `os.replace`). `enable_pointer()` reads it once for the process: from then `root()`, `index_dir()`, every `data_dir` mode, `cache_dir`, `joins_dir` and `owned_entries` are under its root (`update_floor_path` stays at the base); `disable_pointer()`, `pointer_enabled()`, `active_pointer()`, `pointer_as_read()`, `pointer_changed()` (another copy rewrote it). **The marker** `<root>\GenizahSearchPro-data.txt` (`Marker(dataset_id, copy_id, created, state=active | retiring)`; `new_marker`, `read_marker` → `Marker` / `None` / `MarkerBroken`, `write_marker`). Both are `key=value` UTF-8 text with a byte-order mark, `format=1`. **`inspect()`** → `Status(state, pointer, marker, reason)`, `state()`: `ok` (pointer off, or no pointer), `broken`, `pending_move` (`move.json` at the base, its switch not made: **`journal_switched(pointer)`** is true when the pointer names the journal's new copy, and then the new copy is checked as with no journal), `missing` (no folder, no or unreadable marker), `other` (another data set, or `retiring`), `stale` (same data set, another copy), `unsafe` (`access_problem`, skipped for `unprotected`); it reads only the pointer, the marker and the access list. **Who can change a folder:** `rule_problem(Security, trusted)` (owner trusted; a list present; every non-inherit-only allowing entry with `WRITE_MASK` names the user, SYSTEM or Administrators; an allowing entry of another kind fails), `access_problem(path)` (Windows: the rule over `GetNamedSecurityInfoW`; elsewhere: owner and no group/other write), `adoption_problems(folder, limit, check)` (the folder and everything in its `ENTRY_NAMES`, no junction or link on the path or inside, nothing opened), `make_private(folder)` (a protected list for the three accounts; 0700 elsewhere), `is_link`, `link_on_path`. The `_win32_*` functions hold the ctypes calls. Tests: `tests/test_data_location_pointer.py` (two run only on Windows)
- The start gate's reads (2026-12-08): `genizah_app.py` calls `enable_pointer()` before the core import when it runs as the program (a module that imports it does not). `enable_pointer` also notes whether the move journal is there; **`location_changed()`** (the pointer or the journal differs from what this process read: `desktop/data_location_gate.py` restarts) and **`data_lock_path(folder=None)`** (`GenizahSearchPro.lock` beside the entries of `root()` or `folder`). Nothing writes a pointer yet except the gate's own answers, which need one to be there.
- Before the start gate (2026-12-08). `Config` reads `state()` at import (`Config.DATA_LOCATION_STATE`); with it not `ok`, nothing under the data folder is created, opened or read (`shared/config.py`, `genizah_core` loggers and language, `desktop/telemetry.py` consent, `desktop/crash_log.py`). The fault handler (`faulthandler_dump.txt`) is no longer started by `install_exception_hooks`: `desktop/telemetry.py::start_fault_handler()`, which `genizah_app` calls after the start gate, so a second copy that exits as "already running" no longer truncates the running copy's dump. **Function** `marker_holds(pointer)` — the marker read again just before a pickle is opened (`Config.data_may_be_opened`). Tests: `tests/test_data_location_config.py` (the `INDEX_DIR` order in fresh processes), `tests/test_data_location_before_gate.py` (importing `genizah_app` with a missing folder or one without the marker: an audit hook records every open, folder made and file removed)
- What the data uses (2026-12-08): **`walk_entries(entries)`** → `(entry, rel, lstat)` for every file and folder inside the entries (no link followed or listed), **`entries_size(entries)`**, the bytes in the files of `owned_entries` (links inside an entry neither followed nor counted; unreadable parts skipped; called off the UI thread). `STAGING_SUFFIX` and `MOVE_ID_LENGTH`: a move's staging folders are `<entry>.moving-<move_id>`. `Config.INDEX_DIR_SOURCE` says what decided `INDEX_DIR`: `GENIZAH_INDEX_DIR`, `portable`, `pointer`, `legacy` or `default`. Tests: `tests/test_data_location.py`, `tests/test_data_location_config.py`

## desktop/data_location_gate.py

- The start gate (2026-12-08): `genizah_app`'s `__main__` calls **`open_data(parent_pid)`** once the QApplication exists and before any window; it returns a `Gate(outcome, state, locks)`, `outcome` `GO`, `QUIT` or `RESTART`, and `__main__` keeps it (the locks) until the process exits. With the pointer on: the base lock (`<base>\location.lock`; held: the "already running" notice), `data_location.location_changed()` (restart), the state (`inspect()`; not `ok`: `prompt_for(status)` → `Prompt(state, text, answers)` shown by `Dialogs.ask`, answers `TRY_AGAIN` / `CHOOSE` / `USE_OLDER` / `USE_OTHER` / `SET_UP` / `QUIT`, labels from `label(answer)`), the data lock (`data_location.data_lock_path()`; held: the data is in use by another copy), the default folder's first marker (`_mark_default_folder`), then the compatibility lock (`single_instance.acquire_instance_lock`). With the pointer off (`GENIZAH_INDEX_DIR`, portable) only the compatibility lock. A folder is used (`use_folder`: the pointer written) only under the base lock and the folder's data lock, after `data_location.adoption_problems`; then the program restarts (**`leave(gate, ui)`**: `request_restart` + `relaunch_if_requested`; a relaunch that fails says to start the program again). `CHOOSE` (`_choose`) takes the picked folder or its `GenizahSearchPro`, with a marker of the pointer's data set (any, with a broken pointer); another copy of it after `Dialogs.confirm`. **Use it anyway** (2026-12-08, d1): in `use_folder`, a folder the access rule refuses on a drive without permissions (`_without_permissions`: exFAT, from `data_location_pick.system()`) is used after `Dialogs.confirm` with `unprotected=True` in the pointer; links still refuse, without a question. **`SET_UP`** (d1; plan section 3.5) → `_set_up`: `Dialogs.pick_new`, `data_location_pick.check(picked, entries=[], root=<the pointer's folder while it holds a marker, else None>, current=None)` (refusals told, warnings confirmed with "Use this drive"); a folder that holds research data is offered as it is (`use_folder`); otherwise, after a confirmation, `_new_data_folder` makes the folder (private unless `unprotected`; an existing one only when empty or private), and under its data lock writes a new data set's marker and the pointer; the restart opens the first-run window. A state that was not `ok` at import but is now restarts without asking. **A move** (2026-12-08, c3): `pending_move` → `_pending_move`: a journal at `asked` runs at once in `Dialogs.move` (`data_move_window.run`), under the gate's base lock (`_mover`: `Locks(held=...)`); any other, or after a run in this process, asks `CONTINUE` / `CANCEL_MOVE` / `QUIT`; a journal that cannot be read or that the pointer does not match asks `FORGET` / `QUIT` (`data_move.forget`). Moved, unfinished or cancelled: the outcome is told and the program restarts; failed or stopped: told, then asked again. After the switch (`ok`), `_delete_old_copy` runs the mover before the data lock: a file it cannot delete waits for the next start; kept files are told. **`opened()`** (c4): the `Gate` that let this process open its data, with `base_lock`; `desktop/data_move_ask.py` writes a move asked for in Settings under it at exit, through `use_folder` for a folder used as it is. `date_text(created)`: a marker's date. **`self_test()`** — `--self-test-data-location`: `open_data` with every dialog answered Quit and no move run; prints `DATA_LOCATION_OK outcome=<..> state=<..> shown=<..>`. Tests: `tests/test_data_location_gate.py`, `tests/test_data_location_self_test.py` (`genizah_app.py` run as the program, under an audit hook), `tests/test_local_pyinstaller_smoke.py::test_packaged_exe_self_test_data_location`, `tests/test_single_instance_lock.py` (`__main__`'s order)

## desktop/data_location_box.py

- "Where the data is kept", the first box of Settings, Data (2026-12-08; the tab was Data & Index until the six tabs). **`where(config)`** → `Where(folder, index_folder, source)`: the data folder (`data_location.root()`), and the index folder with `Config.INDEX_DIR_SOURCE` when it is not `<folder>\Index`; **`note_text(place)`** names that folder and why (`GENIZAH_INDEX_DIR`, a portable copy, the folder earlier versions used). **`usage_text(used, free, drive)`**, `drive_of(folder)` (the letter; elsewhere the mount point), `free_bytes`, `count_used(config)` (`entries_size` over `owned_entries`), `open_folder`. **`DataLocationBox`** (built by `fill(layout, parent, muted, move)` in `SettingsDialog`): the folder in a read-only left-to-right field, Open folder, the usage line and the note; "Move to another drive..." (`move`: `SettingsDialog._ask_data_move`; off while its questions run, `_ask_move`) with `data_move_ask.together_text()` and `stays_text()`, shown only while `data_move_ask.can_ask()` (c4); `refresh()` (from `SettingsDialog.showEvent`) checks that again, reads the free space at once and counts the size on a worker thread, one count at a time. Tests: `tests/test_data_location_box.py`

## desktop/data_location_pick.py

- Choosing a folder for the research data: its checks (2026-12-08; plan section 3.7; no UI yet). **`check(picked, entries, root, current, system, base)`** (`root=None` with no entries: nothing kept anywhere yet, for the gate's `SET_UP`) → `Check(folder, refused, warnings, found, marker, found_size, unprotected, measured, need, free)`, each reason a `Problem(code, text)`. **`target_folder(picked)`**: `<picked>\GenizahSearchPro` unless the folder has a marker or that name. Refused: `network` (UNC, a remote drive, a letter mapped to a share), `redirected` (a `subst` letter), `unchecked` (no final path), `fat`, `unwritable`, `same` / `inside` / `contains` (against the root and every entry's source, a legacy index included), `base` (inside or around the base folder, which itself is allowed), `link`, `retiring`, `unreadable`, `unmarked` (entries with no marker). Warned: `removable`, `exfat` (`unprotected`). Found: `EMPTY`, `OLDER_COPY`, `OTHER_DATA`. **`Check.move_problems(delete_found=False)`**: `length` (`too_long`: `MAX_FILE_PATH` 259 and `MAX_FOLDER_PATH` 247 with `STAGING_EXTRA`, in UTF-16 units: `path_units`) and `room` (`need` = the data + `MOVE_MARGIN`; an older copy deleted first counts). `measure(entries)` → `Measure(bytes, longest_file, longest_folder)`; `same_path(a, b, case_insensitive)`. **The seam** `System` (`Windows`: `GetVolumePathNameW`, `GetDriveTypeW`, `GetVolumeInformationW`, `GetFinalPathNameByHandleW`, and `fixed_drives()` from `GetLogicalDrives`; `Other` elsewhere, with no fixed drives), `system()`; `within(path, folder, case_insensitive)`. Nothing is created or changed by a check. Tests: `tests/test_data_location_pick.py` (written before the code; two run only on Windows)

## desktop/data_move.py

- Moving the research data to another folder: the engine, with no window (2026-12-08; plan section 3.8). A move always copies, then deletes, under five rules (the copy never changes the source; it holds the base lock, the source's data and compatibility locks and the target's data lock throughout; the switch is one atomic pointer write; only bytes the active copy also holds are deleted, a SQLite database with its `-wal`, `-shm` and `-journal` as one unit; recovery acts only on what it can attribute to this move: the source by its marker's `copy_id` and volume serial numbers, the target by its volume serial number and staging note). **`new_journal(entries, from_root, current, to, delete_source, unprotected, found)`** → `Journal` (`<base>\move.json`; `found`: an older copy of this data set at the target, deleted first), `write_journal`, `read_journal` (`JournalBroken` for one that cannot be read). Steps `ASKED`, `RETIRING`, `COPYING`, `CHECKED`, `DELETING`, `FINISHING`. **`Mover(journal, disk, system, locks, progress, cancelled)`**: `run()` (Continue, from any step), `cancel()` (before the switch), `can_cancel()`, `side()` → `Outcome(result, problem, kept, left, kept_folders)`, result `MOVED`, `UNFINISHED` (the deletion is retried at the next start), `CANCELLED`, `FAILED` (undoing did not finish) or `STOPPED` (nothing changed). Staging `staging_path(to, name, move_id)`, the note `note_path(to, move_id)` (each staging folder's file id), the manifest `manifest_path(move_id)` (each file's size, mtime and sha256). The copy reads `CHUNK` (8 MiB) at a time, hashes, flushes each file to the disk and keeps its mtime; every copy is read back before `CHECKED`. **The seam** `Disk` (every call that reads or changes a disk; `volume_serial` and `file_id` from `os.stat`), `Locks(held, acquire)` (the start gate passes the locks it holds). `shared/data_location.py::write_atomic` writes the journal, note and manifest. `forget(journal)` removes a journal and its manifest, nothing else; the window sets `Mover.progress` and `Mover.cancelled`. Tests: `tests/test_data_move.py` (written before the code; every crash and failure point with Continue and with Cancel)

## desktop/data_move_ask.py

- Asking for a move in Settings (2026-12-08, c4; plan section 3.9 item 2, boards 3 and 6). **`ask(parent, restart, ui, system, relaunch_possible)`** → `MOVE_ASKED`, `SWITCH_ASKED` or `CANCELLED`: only while **`can_ask()`** (the pointer in use, `data_location_gate.opened().base_lock` held) and the program can restart itself; the folder (`Asking.pick`) and its checks (`data_location_pick.check`, in `Asking.run_check` on a worker thread: its window shows past `CHECK_WINDOW_AFTER_MS`, and no click or key is handled until the check ends); `refused` (`CHOOSE` another, `CANCEL`), `warned` (`GO_ON` "Use this drive"; exFAT recorded as `unprotected`), `found` (`OLDER_COPY`: `USE_FOUND`, `DELETE_THEN_MOVE` after `confirm_delete_found`, `CHOOSE`, `CANCEL`; `OTHER_DATA`: `USE_FOUND`, `CHOOSE`, `CANCEL`), then `Check.move_problems` (room counts an older copy deleted first), then `confirm` (**`ConfirmWindow(Summary(from_root, to, size, free))`**: "Move N GB to drive D:?", From / To with Change..., the free space, what happens, the ticked box that deletes the old copy; Cancel / Move and restart). The answer is kept in memory (`asked()`, `forget_asked()`) with `single_instance.restart_generation()`; `restart` (**`restart_program(dialog, window)`**: `request_restart`, Settings accepted, the main window closed) answers whether the restart still stands. **`write_asked(opened, restart_requested, tell)`** in `__main__` after `settle_running_threads()`: the journal (`data_move.write_journal`; the saved export folder forgotten when it is inside the data) or, for a folder used as it is, `data_state.seed_base_floor()` then `data_location_gate.use_folder`; nothing when the restart no longer stands or is another one. `together_text()`, `stays_text(home_folder, temp_folder)`: the box's lines. **Not enough disk space** (2026-12-08, d2; section 3.9 item 3, board 9): **`space_warning(parent, title, text, folder, restart, ui, system, relaunch_possible)`** shows the warning (`Asking.warn_space`) and, when **`can_offer(folder)`** (`can_ask()` and `folder` inside one of `data_location.owned_entries`), adds **`offer_text(folder)`** ("Or move the research data to a drive with more room.", with `roomier_drive`: the fixed drive, `System.fixed_drives()`, with the most free space when it has more than `folder`'s) and "Move the data to another drive..." (`MOVE_DATA`, `move_label()`) beside OK, which runs `ask`; otherwise the plain `QMessageBox.warning`. **`add_offer(box, folder)`**: the same button and line in a question of its own (`GenizahGUI._rebuild_offer_box`, `_index_build_box`). Tests: `tests/test_data_move_ask.py`

## desktop/data_move_window.py

- The move's window (2026-12-08; plan section 3.8, board 7). **`run(mover, cancel=False)`** → the mover's `Outcome`: a `MoveWindow(journal, cancel, after_switch, clock)` runs `Mover.run()` or `Mover.cancel()` on a worker thread (a fault in it ends as `FAILED` rather than hanging) and shows where the data is going, a bar (the copy and the check are each half), `amount_text` with the time left (from `ESTIMATE_AFTER_S`; the check counts), the steps (`Delete the older copy there`, `Copy the data`, `Check the copy`, `Delete the old copy`) and what Cancel does. Cancel and closing the window set `cancel_requested()` until the switch (`DELETING`); after it neither does anything. After the switch (a later start), the window shows only past `AFTER_SWITCH_DELAY_MS`. **`outcome_title(outcome)`**, **`outcome_text(journal, outcome)`**: where the data is, what became of the old copy, kept files or folders (at most `NAMED_AT_MOST`), why a run stopped. Tests: `tests/test_data_move_window.py`

## desktop/crash_log.py

- crash_log.txt, an unhandled exception's traceback (moved out of `genizah_app.py`, 2026-12-08). **Function** `install()` sets `sys.excepthook` to `exception_hook` (append, print, then Python's own hook); `desktop/telemetry.py::install_exception_hooks` chains to it. `crash_log_path()`: `Config.INDEX_DIR`, or the base folder before the start gate with the data folder not `ok`. Tests: `tests/test_crash_log_location.py`, `tests/test_data_location_config.py`

## desktop/index_download.py

- Not enough disk space (2026-12-08, data location d2b; board 9): `DownloadError(message, room_folder)`; the thread keeps `room_folder` when it failed for room in the index folder, and `IndexDownload._finish` says it after `finished`, through **`offer_move_for_room(win, title, text, folder)`** (`data_move_ask.space_warning` with "Move the data to another drive..." while `can_offer(folder)`; otherwise the message as before). `desktop/passage_download.py` does the same for the letter-level index (not during a close). Tests: `tests/test_index_download_qt.py`, `tests/test_passage_download_qt.py`
- No index (2026-12-07): `mark_no_index(win)` turns Search and Analyze off, shows `NO_INDEX` ("There is no search index on this computer yet, so searching is off.") in the index bar with its button `SET_UP` ("Set up the research data..."), which calls `reopen_setup(win)` → `desktop/first_run_data.py::reopen_setup` (the first-run window again for what is still missing, or a hidden download shown). `desktop/index_rebuild_bar.py::IndexRebuildBar.set_action(text, slot)` / `clear_action()`: a button in place of the progress bar; any later message, `begin` or `finish` takes it away.
- The search index as a download (2026-12-06), the default way to get it; the local build stays as fallback and repair. Tests: `tests/test_index_download_qt.py` (Range resume, a server that ignores Range, a mismatching part downloaded once more then refused, a cut connection resumed, a link off the project; the whole download swapped in once no search reads the index; a failed check leaves the index the user had; not beside a local build; Cancel keeps the parts; the startup offer)
- **Function** `fetch_part(get, part, folder, number, cancelled, progress)` — one part to `<INDEX_DIR>/downloads/main-index-<version>/partNNN`, resumed with `Range`, checked for size and SHA-256 (a `.ok` file records it), once more from scratch on a mismatch
- **Class** `IndexDownloadThread(offer, index_dir, sequence)` — the parts, then `shared/index_package.py`'s `extract`, `verify_staged`, `write_source`; `progress(stage, done, total)`, `finished_signal('ready' | 'failed' | 'cancelled', note or reason)`
- **Class** `IndexDownload(win, offer)` — refuses beside a local build, suspends the editions index, shows progress in the index bar, promotes the download (`promote_download`) and swaps it in through `desktop/index_install.py` once nothing reads the index (waits while a build or a search runs), then resumes the editions index; `cancel()` (during the download through the worker; once it has finished, while the install waits for a build or a search, the staging, promoted or not, is discarded and nothing is installed; the parts stay), `shutdown()`. **Functions** `start_index_download(win, offer)`, `active(win)`, `shutdown_for(win)` (closeEvent); `build_may_start(win, at_exit)` (called by `GenizahGUI._start_index_build`): while a download is active, the pending swap included, a local build is refused with the reason; at exit the download is abandoned (parts kept) and the build runs
- An offline data pack (2026-12-06): `IndexDownload(from_file=True, thread_factory=...)` with an `IndexDownloadThread(get=Pack.get)`: the parts are copied into the parts folder through `fetch_part`, which hashes them (no `.ok` marker is written by hand), then the package's own checks; the bar says "Installing the search index from the file"; `fetch_part` reports a `PackReadError` as "The file could not be read"
- **Function** `offer_index_setup(win)` — at startup (`genizah_app.py::on_startup_finished`): delegates to `desktop/first_run_data.py::offer_setup` (no index: `mark_no_index`, Search and Analyze off with the reason, the index bar says so; then the first-run box). `IndexDownloadThread` with no `get` downloads through `shared/data_http.py`

## desktop/index_install.py

- **Function** `swap_staged_now(win, at_exit)` → `('busy', names)` / `('failed', error)` / `('swapped', old)` (2026-12-06, out of `GenizahGUI._install_staged_index`): the staged index (`tantivy_db.new`, a build beside the live one or a checked download) swapped in only when `_index_readers_busy()` is empty; the index the user had is reopened on a failure; the new one reopened and its browse map replaced, the old folder removed. Tests: `tests/test_desktop_index_rebuild_progress.py`, `tests/test_index_download_qt.py`

## shared/index_provenance.py

- The main index's build record (2026-12-06): `tantivy_db/index_provenance.json`, written by `Indexer._build` (`write_provenance`) before the completion marker, which names its SHA-256 and shares its `build_id`: builder version, analyzer hash, tantivy version, format, schema hash, the corpus files and `libraries.csv` hashed, document count. `check_against_index(db)` (packager: the record against the index), `check_inputs(record, corpus, libraries_csv)`, `compat_problems(record)` (the app: against this build), `analyzer_hash()` (definitions and the tokens of a golden sample), `schema_hash_of(db)`, `expected_schema_hash()`, `num_docs_of(db)`, `read_provenance`. Tests: `tests/test_index_provenance.py` (every refusal; the builder's source pinned to `shared/indexer.py::INDEX_BUILDER_VERSION`)

## shared/index_package.py

- The prebuilt index's package (2026-12-06): `pack(index_dir, out_dir, corpus, libraries_csv, version, tag)` (refused by `packing_problems`, also for any file in `tantivy_db/` the index does not use, `stray_files`; tar of `index_files`: the main index's and `seams/`'s `meta.json`, `.managed.json` and the segments `meta.json` names, `index_format.json`, `index_provenance.json`, `seams/seam_format.json` (2026-12-07; never the locks or an installed index's `ATTRIBUTION.txt` / `index_source.json`), `browse_map.pkl`, `FILES.json`, `ATTRIBUTION.txt`, zstd, split by `split_file` at 1,900 MiB; returns the list entry with the build record and its SHA-256), `extract(parts, index_dir, max_bytes)` (regular files under the expected names only, into `tantivy_db.download`), `verify_staged(index_dir, entry, libraries_csv)` (FILES.json, the entry, the record against this build, the document count; a note when the catalogue differs), `write_source`, `promote_download` (to `tantivy_db.new`), `discard_download`, `part_entries`. Tests: `tests/test_index_package.py`

## shared/passage_package.py

- The letter-level index as a download (2026-12-07, decision 0013), modelled on `shared/index_package.py`: `pack(index_dir, out_dir, corpus, version, tag, app, level, limit)` (refused by `packing_problems`: it must open, have this checkout's layout, and name the `--corpus` file's size and SHA-256 among its sources; tar of `passage_index/` (`FILES`, and `excluded_records.tsv` when built), `FILES.json`, `ATTRIBUTION.txt`, zstd, split at 1,900 MiB; the entry, kind `passage-index` (`KIND`, name `NAME` = `letter-level-index`), carries `files_sha256`, `manifest_sha256`, `layout`, `counts`, `corpus`, `attribution`). `extract(parts, root, max_bytes)` into `<root>/passage_index.download` (`DOWNLOAD_DIRNAME`; only the names a package holds, regular files, no more bytes than listed); `verify_staged(root, entry)` (every file against `FILES.json`, `FILES.json` and the manifest against the entry, the layout against this build, `open_index`); `write_source` (`index_source.json`, `SOURCE_FILE`: downloaded, version, sequence); `source_record`, `index_bytes`, `discard_download`, `staging_path`. No Qt. Tests: `tests/test_passage_package.py` (fixture `tests/passage_package_fixture.py`)

## scripts/build_passage_package.py

- The publisher's packaging of the letter-level index (2026-12-07): `--passage-dir` (the lifecycle's root or its `current/`), `--corpus` (the `Transcriptions.txt` it was built from), `--version`, `--out`, `--previous` (writes the next list, `manifest-<seq>.json`, with `letter-level-index` added; given the list `build_index_package.py` just wrote, one list carries both indexes), `--measure`. Parts go to the release `index-<version>`; it unpacks them again and runs the app's check before writing `letter-level-entry.json`. Tests: `tests/test_passage_package.py`

## desktop/passage_offer.py

- When letter-level search has no index (2026-12-07, the approved board): one question in place of the old build-only box and the silent switch back to chunk search. **Function** `ask(win, explicit, list_result, run_box, data_dir)` — reads the list in a thread (`data_manager.ListThread`), then `LetterLevelQuestion`; called by `GenizahGUI._maybe_offer_passage_build` at startup (once per launch, unless `passage_build_prompt` = never, `NEVER_KEY`) and on picking letter-level search without the index (`explicit`: no "Do not ask again"). **Class** `LetterLevelQuestion(parent, offer, corpus_here, corpus_offer, explicit)` — `HEADING`, `BODY`, the sizes (`DOWNLOAD_LINE`, `BUILD_INSTEAD_LINE` / `BUILD_LINE`, `CORPUS_FIRST`); **Download (N GB)** (default), **Build here instead** / **Build here**, **Later**. **Function** `act(win, box, result)` — Download starts `desktop/passage_download.py` with **Class** `DownloadProgress(win, dl)` (a window of its own: the figures, Cancel); Build here runs `run_passage_index_build(confirm=False)`, after downloading `Transcriptions.txt` in an update window when it is not here (`_corpus_then_build`); Later saves Do not ask again. `offers_of(result)`: the letter-level entry of this layout and the transcriptions'. Nothing to offer: silent at startup, a note (`NOTHING`) when asked for. Tests: `tests/test_passage_offer_qt.py`, `tests/test_desktop_passage_gate.py`

## desktop/passage_download.py

- The letter-level index's download (2026-12-07). **Class** `PassageDownloadThread(offer, root, sequence, get, release_live_state)` — the parts through `desktop/index_download.py::fetch_part` into `<root>/downloads/letter-level-index-<version>/` (resumed, hashed, kept for a resume), then `shared/passage_package.py`'s extract, check and source record, then `desktop/passage_lifecycle.py::run_install_and_swap` with the window's release seam, tried again every `RETRY_SECONDS` while a letter-level search holds the index ('readers_active': the lifecycle hands the download back); **signals** `progress(stage, done, total)` (download, unpack, check, `INSTALL`), `finished_signal('done' result | 'failed' reason | 'cancelled')`. **Class** `PassageDownload(win, offer, root, thread_factory, ask, from_file)` — refuses beside a local build (`_passage_build_in_flight`), connects the window's `_passage_release_requested` to `_on_passage_release_requested` while it runs, installs the swap's index into the slot (`install_passage_state`) and re-applies the method gate (`_honour_deferred_comp_method`, `_apply_default_comp_method`, `_revalidate_comp_method`), as the end of a build does; during a close it installs nothing; **signals** `progressed`, `finished(bool, str)`. **Functions** `active(win)`, `start_passage_download(win, offer)`, `running(win)`, `cancel_for_close(win)` (the window's close cancels it and waits, `GenizahGUI._passage_workers_busy` / `_defer_close_for_passage`), `shutdown_for(win)`, `parts_dir(root, version)`. `GenizahGUI.run_passage_index_build` and `_maybe_offer_passage_build` refuse / stay silent while it runs. Tests: `tests/test_passage_download_qt.py`, `tests/test_desktop_passage_gate.py`

## desktop/passage_build_end.py

- What a letter-level build's end says when it brings no new index (2026-12-08), for both slots (`local`). Decided from the slot, not the status: **Function** `index_in_use(local)` (`passage_lifecycle.passage_available()`, `passage_local.local_passage_available()`). **Functions** `swap_failed(win, status, index, local)` — the finished handler's last branch: no index came back and none is in use (a first build that failed) opens `no_index`, else the status line "could not be replaced. The previous index is still in use."; `cancelled(win, local)` — names the existing index only when there is one; `raised(win, local)` — a build that raised or returned `error`; `no_index(win, status, local)` — the "Build failed" dialog, with `locked` worded as another window or program working on it and the lock file logged. Called by `GenizahGUI._on_passage_build_finished` / `_cancelled` / `_error` and their `_on_local_passage_build_*` twins. Strings: their own block in `shared/genizah_translations.py`. Tests: `tests/test_passage_build_end_messages.py`

## desktop/list_export.py

- The Lists tab's export (2026-12-05), moved out of `genizah_app.py`; `GenizahGUI`'s methods of these names are these functions (`_export_list_format = list_export.export_list_format`), the window first. Every file goes through `_save` → `desktop/export_save.py::save_export` (a file open in Excel or Word asks Retry / Save under another name / Cancel); any other error, building or writing, shows "The list could not be exported" with the reason. Tests: `tests/test_list_export.py`, `tests/test_export_locked_file_sites.py`
- **Function** `excel_sheet_title(name)` — none of `[ ] : * ? / \`, no leading or trailing apostrophe, at most 31 characters, never empty or `History`. Default file names use `desktop/export_save.py::safe_file_stem`
- **Function** `export_list_format`, `format_item_text`, `export_as_text` / `export_as_json` / `export_as_excel` / `export_as_word`, `save_text_to_file`, `copy_to_clipboard`, `send_by_email`

## web/pages/search_input_notice.py

- **Class** `InputNotice` — the line under the search page's count, moved out of `create_search_page` (2026-11-29): "Searched as a shelfmark", the near spellings (the English query's question and "Searched the catalogue records" went in v12.0.0: an English query is searched as typed), and "Did you mean <Hebrew>?" after an empty text search. Since 2026-12-05 (GS-104) also the page's `refs.empty_state_actions`: `render_empty_state_actions` draws the empty state's other Transcriptions choices and its re-runs in Variants / Fuzzy / the catalogue, and the catalogue count looked up after an empty text search is written onto that catalogue button (hidden at 0) instead of a second notice. A re-run runs the search's own query as text (`as_text`: no shelfmark or English-query routing); one that begins with a sign character gets the target mode's sign and a space first (`rerun_box_text`). Since 2026-12-09 also the link "Search as a passage in Parallels Search" (`_parallels_link`, where `passage_available()`), and the offers counted (PostHog `search_suggestion`, `_count_shown` once per `search_generation`, and on taking; `_offer_props`: `kind`, `mode`, `position`, `words`, `script`, never the query). Tests: `tests/test_web_translations_search.py`, `tests/test_search_empty_state.py`, `tests/render_smoke/test_search_box_input_render_smoke.py`

## web/pages/search_advanced_row.py

The Search page's Advanced row, moved out of `create_search_page` (2026-12-09): Standard and Regex, each with its "?" (Standard's lists the signs), a divider, then the four switches that widen each word and their "?" (the desktop's: `desktop/regex_switch.py`). Tests: `tests/render_smoke/test_regex_switch_render_smoke.py`.

- **Class** `AdvancedRow(choose_mode, mode)` — builds the row: two one-choice `ui.radio`s, Standard (value 'responsa') and Regex ('Regex'), each followed by its "?" and with that "?"'s lead as its tooltip; choosing one calls `choose_mode`. `switches` are Variants, Judeo-Arabic, Flex Spacing and Bidirectional Gap. `sync(mode)` (on every value of the mode list, one set in code too) shows the row in Advanced and Regex, chooses Regex in Regex, and hides the divider, the switches and their "?" while Regex is chosen.
- **Constant** `ADVANCED_MODES` — `responsa`, `Regex`.

## web/pages/search_variant_choice.py

The Search page's mode list and the choice beside it once Variants is chosen (2026-12-09; the desktop's: `desktop/variant_choice.py`). `mode_options` builds the list in its order (Exact, Variants, Advanced, then Title, Catalog, Shelfmark, PGP Tags), keeping a choice for the Extended and Maximum levels (labelled as Variants), Fuzzy (`shared/option_help.py::FUZZY_CHOICE`) and Regex; `hide_choices` keeps those out of the menu and the arrow keys by position (NiceGUI hands Quasar an option's position as its value; `web/components/new_mark.py::option_slot`'s `hidden`), so links, saved modes, history items and the signs still choose them. `VariantChoice` is the row: the levels as a toggle, the × box, then a clearable **~ Fuzzy** toggle and the "?" (`ticked` ticks Fuzzy or the level); with the slider, the slider row's Fuzzy. `list_picked` opens the visitor's remembered level when Variants is picked in the list, never Fuzzy. Tests: `tests/render_smoke/test_fuzzy_choice_render_smoke.py`, `tests/test_option_help.py`.

- **Function** `split_main_row(row, query_side_items)` — the search line's two sides (`web/static/common.css`): the query, then what a mode shows or hides (the Gap, Tabular Search, the Transcriptions), take the room the other side leaves; the mode list, Search and the tool buttons keep their width and place in every mode, and take a line of their own, in every mode alike, where the line is too narrow for both.

## web/pages/search_empty_state.py

The search page's results area when it has no rows to show (2026-12-05, GS-104 (a)): it said "Ready to search." before any search and after a search that found nothing alike. `render_results` (`search_results.py`) calls `render_empty_state`. Tests: `tests/test_search_empty_state.py`.

- **Function** `empty_state_kind` — pure: `IDLE` (nothing finished: "Ready to search."), `ZERO_IN_SCOPE` (a search within results found nothing; only while a chain exists), `HIDDEN` (every row filtered out), `NO_RESULTS` (finished, found nothing). "Finished" is `SearchUIState.search_finished()` (progress 1.0, not running).
- **Function** `retry_modes` — pure: the offers in the order shown, `shared/empty_search_offers.py::offer_order`'s (since 2026-12-09 by the query; before, always Variants, Fuzzy, Catalog), with `'parallels'` where letter-level parallels are served (`parallels_offered`).
- **Function** `run_query_and_mode` — the query and page mode of `search_state.last_run` (`literal` is Exact).
- **Function** `bidi_query_html` — the translated sentence with the query in `<bdi dir="auto">`, escaped.
- **Function** `render_empty_state` — the state drawn in `refs.results_container`; actions from `refs.empty_state_actions`.

## web/pages/search_result_filters.py

- **Class** `FilterMenus` — the three-way result filters' menus (Prints, PGP, Scholarly transcriptions, "Matched in") with each option's count (2026-11-29). Tests: `tests/test_result_filter_menu_counts.py`
- **Class** `MatchedInChip` — the "Matched in" chip: chosen, persisted, revealed over results that offer it. Tests: `tests/test_web_matched_in_filter.py`

## scripts/search_recall.py

The search recall harness's words, gold and searches (2026-12-05, revised 2026-12-06; method and output: `docs/guides/SEARCH_RECALL_HARNESS.md`). Measures the word search modes against scholarly editions placed on index pages by the editions builder; changes nothing in the product. Tests: `tests/test_search_recall.py` (a tiny index from `tests/responsa_index_fixture.py`, tiny FGP / PGP sidecars).

- **Function** `provenance_mask` / `edition_tokens` / `strongest` / **Class** `TextRefused` — what the editor says of every word (`TAGS`: as_written, supplied, deleted, corrected, interlinear, doubtful, lacuna, line_broken, other), from the original text under the row's convention (`CONVENTION_GENUZOT` / `CONVENTION_STANDARD`), through the cleaner's character map; a text whose map fails or whose cleaned tokens do not each come from one word of the original is refused with its pages; only as_written words are sampled
- **Function** `token_reason` / `make_token` / `human_tokens` / `clean_spans` / `htr_tokens` / `strip_marks` — a cleaned edition's tokens and why a form is no query word; a machine transcription's words as Exact's whole-word test reads them
- **Function** `classify_word` / `classify_phrase` — what the page's HTR holds of a word (`CLASSES`) or a phrase (`PHRASE_CLASSES`)
- **Function** `align_readings` / `count_confusions` / `letter_events` — each occurrence's HTR reading and the letter confusions and spacing errors between anchors
- **Function** `gold_units_from_documents` / `genuzot_rows` / `edition_documents` / `collect_gold` / `read_gold` / `file_hash` — the located parts of `shared/editions_indexer.py`'s documents as `GoldUnit`s (tokens with tags; parts of one edition on one page joined, `PART_BREAK`); the convention checked by reproducing the builder's text
- **Function** `split_of` / `page_order` / `choose_unit` / `page_queries` / `page_readings` — the split by manuscript, the seeded page order (a page with two texts of one source left out), one occurrence per band with its `weight` and one phrase per page (`Query`), the `FLAG_MISPLACED` flag
- **Function** `mode_configs` / `fresh_variants` / `run_search` / `restricted_outcome` / `ranked_outcome` / `page_versions` — each mode as `web/variant_preferences.py::default_search` runs it (`ModeConfig`), searched restricted and complete (`budget_cut`: the variant budget), or as the website shows it (each row's page, snippet, sys_id and shelfmark kept for the review's sheet)
- **Function** `overran` / `overrun_limit` / `overrun_counts` / `overrun_line` — a search longer than the time limit and `OVERRUN_GRACE_S` (`OVERRUN_RULE`): dropped on its first overrun (`overruns.jsonl`), stored flagged on its second; the counts `dropped_and_rerun`, `kept_after_second_overrun`, `awaiting_rerun`
- **Function** `write_queries_csv` / `write_confusions_csv` / `read_jsonl` — the files for reading

## scripts/search_recall_stats.py

The search recall harness's numbers (2026-12-06).

- **Function** `point_estimates` / `bootstrap` / `estimate` / `items_of` / `wilson` — page-weighted (headline) and occurrence-weighted estimates, manuscripts resampled whole
- **Function** `summarize_restricted` / `summarize_paired` — words and phrases apart, with and without flagged pages, misses by variant budget; every pair of modes on the same words and weights
- **Function** `ranked_cause` / `summarize_ranked` — recall as a user gets it (every miss counts, `RANKED_CAUSES`) beside the labelled conditional figure; expansion share; gold-judged precision
- **Function** `audit_pages` / `write_placement_audit` / `read_placement_audit` / `placement_bound` / `placement_bounds` — `placement_audit.csv` (`AUDIT_PAGES`, `AUDIT_COLUMNS`), its verdicts' error rate, and the bound on the recall of correctly placed pages, claimed only from a marked audit
- **Constant** `TRAINING_OVERLAP_LABELS` / `BUDGET_SIGNAL_NOTE` — the labels every output carries for `--training-overlap`, and how a restricted search's cut-off signal is read
- **Function** `load_registration` / `holdout_slice` / `recall_ledger` — the holdout registration (its hash its id), slices of `SLICE_PAGES`, and `EvalLedger` with the pages a registration consumed (`CONSUMED`)
- **Function** `check_holdout_registration` / `decision_rules` — what a holdout run is held to (`HOLDOUT_REQUIRED`: time limit, matching route, training overlap, resamples, the index's `INDEX_KEYS`, a non-empty freeze) and the registration's `cells` and `guards` as rules a program applies (`RULE_STATISTICS`, `RULE_KEYS`); refused, naming the rule, when one could not be computed
- **Function** `paired_items` / `paired_share_bootstrap` — a paired difference on the same queries as `estimate` items; the difference of two pooled shares with its bound, words resampled (the review guard)

## scripts/measure_search_recall.py

The search recall harness's run (2026-12-05, revised 2026-12-06): gold, sample, the searches, the summary, all under `--out` (refused inside the repository); resumable by (mode, query), bounded by `--limit`, `--max-minutes`, `--max-rss-mb`, `--query-timeout`. Exit 0 complete, 3 stopped early, 2 refused.

- **Function** `main(argv, engine_factory=None, folio_images_for=None)` / `run` — the run; the tests inject the engine and the NLI images
- **Function** `resolve` / `check_inputs` / `ensure_run` / `ensure_gold` / `ensure_sample` — defaults, or a holdout registration's values with any differing argument refused; refusals before anything is written; a directory holding another run is refused (`run.json`), and a holdout run resumed on another commit than the one that started it; the gold, the sample and `placement_audit.csv` made once and reused on resume
- **Function** `check_exact_code` / `head_commit` / `resolve_commit` / `changed_tracked_files` / `check_index` — a holdout run, its review and its decision run only with HEAD exactly the registration's `freeze.dev_commit` (a short id resolved) and no change to a tracked file; the index must be the registered one (meta.json's sha256, documents, format), checked before `run.json` is written
- **Function** `holdout_guard` — before the first query: the slice's pages recorded as consumed; a page any earlier run consumed refuses the run unless `--another-look`, then recorded and reported as look N; this directory's run resumed
- **Class** `Tally` — the gates: Exact must find the words the HTR page holds exactly (`SELF_CHECK_AFTER`, `SELF_CHECK_MIN`), and errors stay under `MAX_ERROR_SHARE`
- **Function** `judge_factory` / `write_summary` / `paired_dump` / `print_table` / `page_image` — the gold-judged precision, `summary.json`, the unweighted paired files, the console tables, an audited page's NLI image

## scripts/decide_search_recall.py

The decision of a registered holdout question (2026-12-07; `docs/guides/SEARCH_RECALL_HARNESS.md`, "Deciding a holdout question"): reads the registration, the holdout run's own files and a scored review, recomputes every bound with the registered seed and resamples, prints and writes `decision.json`. Exit 0 PASS, 1 NOT PASSED, 2 refused. Tests: `tests/test_search_recall.py` (runs written by hand).

- **Function** `main` / `decide` / `load_run` / `load_run_files` — refused unless the run is this registration's (`holdout.json`), complete and recorded in its ledger, and this checkout is exactly its `freeze.dev_commit` (`measure_search_recall.check_exact_code`); the run's files, complete, with its searches over the time limit (`load_run_files` asks nothing of `holdout.json`); the registration's `secondary` claims computed as paired rules and written apart (`secondary`), never deciding
- **Function** `paired_rule` / `time_rule` / `review_rule` / `_verdict` — a paired difference's one-sided bound (restricted: errors left out, `left_out_for_errors`; unrestricted `user_recall@k`: an error a miss, `errors_counted_as_misses`); mean seconds, the second configuration over the first, in each kind of search named; the share of judgeable rows that hold the word. Each rule is decided on its unrounded value (`value_unrounded`); figures are written to 4 places (`_r4`)
- **Function** `read_review` / `run_rows` — the scored review (`REVIEW_FORMAT`, `VERDICTS`) checked against the run's own rows: every word of the registered length, every row 1..rows_per_word at its place

## scripts/search_recall_review.py

The blind review of a registration's review guard (2026-12-07; `docs/guides/SEARCH_RECALL_HARNESS.md`, "The blind review"). Exit 0 done, 2 refused. Tests: `tests/test_search_recall.py` (runs written by hand).

- **Function** `check_holdout_code` — for a holdout run, `sheet` and `score` run only on the registration's frozen code, exactly (`measure_search_recall.check_exact_code`); a trial sheet is not checked
- **Function** `main` / `write_sheet` / `build_sheet` / `load_run_for_sheet` — `sheet`: the guard's rows from the complete run (this registration's holdout run, or a trial run drawn as the registration draws), pooled by word, page and matched text, ordered by the guard's `sheet_seed`; `sheet.csv` (`SHEET_COLUMNS`, no configuration, no rank), `key.jsonl`, `sheet_meta.json` (`SHEET_FORMAT`)
- **Function** `score` / `read_verdicts` / `verdict_of` — `score`: the judged sheet (CSV or JSON lines) joined with the key into the scored review `decide_search_recall.py --review` reads; `VERDICT_ALIASES`; refused on an unjudged, doubled or foreign item, an unknown verdict, moved rows, or another key or guard

## scripts/measure_offers_vs_editions.py

The offers after an empty text search, checked against the scholarly editions (2026-12-09): on the harness's `tune` gold (a harness run's `gold.jsonl`), phrases of 2, 3 and 5 words and passages of 8-10 words drawn from the editions' `as_written` words; the truth of each is the manuscripts whose edition holds it (an Exact search of the editions); each offer searches the HTR restricted to those manuscripts and is judged by manuscript, with the harness's 60% coverage rule. Writes only under `--out` (refused inside the repository); resumes by query. Exit 0 complete, 3 stopped early, 2 refused. Tests: `tests/test_measure_offers_vs_editions.py`.

- **Function** `spans` / `draw_queries` / `interleave` — the phrases a page affords (never across an excluded word or a part break; passages of `PASSAGE_MIN_LETTERS`), at most one per manuscript per length (`LENGTHS`) by seeded hash, a phrase of words all on more than `FREQUENT_PAGES` pages skipped and counted; the lengths run in turn
- **Function** `make_judge` / `outcome` / `drop_policies` — a row right when its manuscript is in the truth, wrong when the edition on its page covers `JUDGE_MIN_COVERAGE` of the HTR page's letters, else not judged; one offer's outcome for one query; one word dropped as three policies (`DROP_POLICIES`: best version, most rows, fewest rows above zero), each taking every version's time
- **Function** `aggregate` / `precision_at` / `suggested_order` / `tables` — per length and offer: recall, rescue where Exact finds no truth manuscript, precision at 10 and 50 (pooled judged rows), rows not judged, rows and seconds; the order (precision at 10 on the rescued queries at least `ORDER_MIN_PRECISION`, by rescue, then the noisy ones); `summary.md`
- **Class** `Searcher` — the research worker's engine with the editions attached (the truth) and the passage index (Parallels, `restrict_sys_ids`); a row found only in a V0.7 copy is left out
