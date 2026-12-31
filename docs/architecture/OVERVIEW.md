# GenizahSearch -- Architecture Overview

> Last updated: 2026-11-23
>
> This page is the **current-architecture** authority for where code and data live and who owns
> them. It supersedes the "Architecture" and "Key Files" sections that `CLAUDE.md` carried until
> 2026-09-18, the file listing `docs/FILE_INDEX.md`, the codebase map of 2026-02-05 (both kept in
> the private repository) and the directory tree in `docs/guides/DEVELOPER_GUIDE.md`. Companion pages:
> [DATA_LIFECYCLE.md](DATA_LIFECYCLE.md) (one row per data artifact) and
> [docs/decisions/](../decisions/README.md) (the binding decisions behind this layout).
>
> It is deliberately not an inventory. Counts and per-file listings drift; the tests linked below
> are what keep the rules true.

## One system, two applications

```
                 shared/  (search, metadata, sidecar services, discovery, passage matching)
                    ^                                   ^
                    |                                   |
   web/ (NiceGUI + FastAPI /api/*)          desktop/ + genizah_app.py (PyQt6)
   genizahsearch.com                        GenizahSearchPro.exe (PyInstaller + Inno Setup)
        |                                            |
        +------------- Supabase (community data: auth, lists, corrections, comments, reviews;
        |                        + the PGP reference tables that pgp.db is exported from)
        |                                            |
   Tantivy indexes + SQLite sidecars           Tantivy indexes + SQLite sidecars (downloaded)
```

Both applications are maintained. They share the search engine, metadata, variants, the sidecar
service layer, discovery and passage matching through `shared/`. Read-only reference data is
served from local SQLite sidecars and Tantivy indexes; Supabase holds the community data and is
the source the PGP sidecar is exported from
([decision 0002](../decisions/0002-sidecars-instead-of-a-backend-process.md)). There is no
standalone backend process -- but **FastAPI is live**: NiceGUI's `app` is a FastAPI instance,
`/api/*` routes are registered in [web/api.py](../../web/api.py) and a dedicated sub-app is
mounted at `/api` in [web/main.py](../../web/main.py).

## Entry points

| Surface | Start | Notes |
|---|---|---|
| Web app | `python -m web.main` ([web/main.py](../../web/main.py)) | port 8081 by default (`GENIZAH_PORT`; in dev the next free port above it); `/api/*` is the public Search API ([docs/SEARCH_API.md](../SEARCH_API.md)) |
| Local web-server manager (dev only) | `python scripts/server.py start\|stop\|status` ([scripts/server.py](../../scripts/server.py)) | spawns `web.main` detached and keeps a PID file; production uses the `genizah-web` systemd unit instead |
| Desktop app | `python genizah_app.py` ([genizah_app.py](../../genizah_app.py)) | the frozen build is `dist/GenizahSearchPro/GenizahSearchPro.exe`, produced by [build_app.bat](../../build_app.bat) from the checked-in [GenizahSearchPro.spec](../../GenizahSearchPro.spec); the installer by [CompileScriptGenizah.iss](../../CompileScriptGenizah.iss) |
| Index build | `python build_index.py [main|lab]` ([build_index.py](../../build_index.py)) | builds the Tantivy indexes from the transcription inputs |
| Tests | `python scripts/run_local_tests.py` ([scripts/run_local_tests.py](../../scripts/run_local_tests.py)) | the bounded runner ([decision 0003](../decisions/0003-bounded-test-runner.md)), with its pytest plugin in `scripts/lane_plugin/` (removes a passing test's `tmp_path`); `python scripts/run_gui_tests.py` for the Qt lane; `--local-data` is the release's local lane (the `needs_local_data` tests, `tests/needs_local_data.py`); [scripts/fold_lane_timings.py](../../scripts/fold_lane_timings.py) folds the public CI's uploaded timings into `tests/lane_durations.json` |
| Doc gates | `python scripts/check_docs.py` ([scripts/check_docs.py](../../scripts/check_docs.py)) | links, outdated terms, size ceilings, contract-header dates |
| Browser extension | `python extension/build.py` ([extension/build.py](../../extension/build.py)) | Chrome and Firefox ZIPs |

## Components, by subsystem

Curated pointers, not a listing.

- **Search and metadata (`shared/`).** The Tantivy search, variant expansion
  ([shared/variants.py](../../shared/variants.py)), codicological and responsa helpers (the
  Responsa word compiler, one meaning of a query on every search path, is
  [shared/responsa_match.py](../../shared/responsa_match.py)),
  metadata and shelfmark handling ([shared/shelfmark_bridge.py](../../shared/shelfmark_bridge.py),
  [shared/sys_id_patterns.py](../../shared/sys_id_patterns.py) -- the single definition of a
  sys_id pattern; [shared/cudl_identity.py](../../shared/cudl_identity.py) -- the only decision
  of which Cambridge CUDL item a record links to), and the sidecar services (`shared/*_service.py`: PGP documents, FJMS
  enrichment, NLI cross-reference, FGP transcriptions, translations, visual similarity, puzzle, the
  shelf tree of [shared/shelfmark_tree_service.py](../../shared/shelfmark_tree_service.py)).
  [genizah_core.py](../../genizah_core.py) is a permanent facade over these
  ([decision 0001](../decisions/0001-permanent-genizah-core-facade.md)).
- **Web (`web/`).** [web/main.py](../../web/main.py) wires pages, middleware and the API;
  `web/pages/` holds one module per page, `web/components/` the reusable pieces;
  [web/safe_storage.py](../../web/safe_storage.py) is the chokepoint for per-user state
  ([docs/guides/MULTITENANT.md](../guides/MULTITENANT.md));
  [web/supabase_client.py](../../web/supabase_client.py) talks to Supabase.
  [web/error_tracking.py](../../web/error_tracking.py) sends the server's unhandled exceptions to
  PostHog error tracking, through `shared/posthog_server.py`'s queue, rate-limited and scrubbed.
  [web/verbatim.py](../../web/verbatim.py) marks what a browser's translation of the page must
  leave as written (`translate="no"`): a manuscript's text, a shelfmark, a dictionary's forms, a
  typed query. A new place that shows one uses it; a translation of a manuscript stays translatable.
  [web/pages/help.py](../../web/pages/help.py) draws the Help, a page for each topic, from
  `shared/help/*.md` ([shared/help_source.py](../../shared/help_source.py)), which is also the source of the
  desktop's `Help.html` (`scripts/build_help.py`). The pictures in it, `shared/help/pictures/`, are taken by
  `scripts/build_help_pictures.py` and `scripts/build_help_pictures_desktop.py`.
  [web/video_tour.py](../../web/video_tour.py) holds the video tour's YouTube address, chapters
  and words: the Start page lists the chapters at `/start#tour`, and home and Help link there.
  [web/components/midrash_link.py](../../web/components/midrash_link.py) draws every link to
  MiDRASH's search of full manuscripts on its own site (home, search page, Parallels Search);
  the addresses, the mode mapping and the switch are
  [shared/midrash_mss.py](../../shared/midrash_mss.py). Links only: nothing reads that site. Each
  note's X hides them all for that reader; Settings (Display) shows them again.
  [web/tool_icons.py](../../web/tool_icons.py) draws the site's own icons (the drawings are
  [shared/tool_drawings.py](../../shared/tool_drawings.py), which the desktop draws too): one for each tool in
  the side menu and on the home page's cards, and the home page's Catalogue Search card and More
  tools row (inline SVG through Quasar's icon component, in the text's colour). It also names the header's mark, a picture: the app icon's fragment cut from its
  mount (`web/static/genizah-fragment-mark.png`). Every other icon is Material's font; the menu's
  other rows use its outlined style, the drawings' weight.
  [web/phone_bar.py](../../web/phone_bar.py) is a phone's bar at the screen's foot (640px and
  under): Home, Search, Browse, Parallels and Menu, each an icon with its word. It is Quasar's footer,
  so the layout keeps its room; the side menu's button, What's New and the theme button leave the
  header there (`web/main.py` puts What's New in the side menu on a phone), and what floats at the
  foot rises by `--phone-bar-room` (`web/static/common.css`).
  [web/components/tool_card.py](../../web/components/tool_card.py) is a tool's card (its drawing
  beside its name and line), the home page's and the About page's.
  [web/components/info_page.py](../../web/components/info_page.py) is the information pages' one
  look (About, Download, Accessibility): the Start page's top block, the home page's headings,
  notes and figures, theme variables only (`tests/test_info_pages.py`).
  [web/hit_marks.py](../../web/hit_marks.py) marks a search hit in a page's text for Quick View
  and Browse (the search's pattern, else its matched text across line breaks), and
  [web/first_hit.py](../../web/first_hit.py) scrolls the text pane to the hit, which
  [shared/snippet_hit.py](../../shared/snippet_hit.py) finds by its snippet's words; the desktop
  twin is `desktop/widgets::scroll_to_first_match`, and
  [desktop/browse_hit.py](../../desktop/browse_hit.py) keeps Browse's: the folio a result opened on,
  its hit scrolled to and the transcription chosen to hold it.
  [shared/word_positions.py](../../shared/word_positions.py) matches the text on show to a reading
  with positions and [shared/word_positions_service.py](../../shared/word_positions_service.py)
  serves them: Browse, and the website's Quick View, mark a word's place on the image and the word at a place
  ([web/components/word_positions.py](../../web/components/word_positions.py) with
  `web/static/js/word_positions.js`; [desktop/word_places.py](../../desktop/word_places.py), the mark and its options
  [desktop/word_place_mark.py](../../desktop/word_place_mark.py)); the desktop does the same where the pane has
  several texts and images, on the Reading Desk and in All pages
  ([desktop/word_places_views.py](../../desktop/word_places_views.py)).
  [shared/text_corrections.py](../../shared/text_corrections.py) leaves out of MiDRASH's transcriptions the pieces that
  belong to another manuscript, where a text is read: `SearchEngine.searcher` is its `CorrectingSearcher`, and a reader of
  the index's texts that goes round it shows and finds what was removed. The letter-level search blanks the same letters
  ([shared/passage_search.py](../../shared/passage_search.py)), and `published_text` gives the text as published.
  [shared/new_pages.py](../../shared/new_pages.py) adds the pages that only the newer readings have: `_load_browse_map` has
  them, `base_browse_map` has the index's own, and such a page's text is its reading, with `reading['only']`. These readings
  are named Dicta, not MiDRASH-Dicta (`reading['source']`, `new_readings.name_of`), and have a credit of their own.
  [shared/reading_differences.py](../../shared/reading_differences.py) compares the automatic readings of a page
  (MiDRASH-v0.8, MiDRASH-Dicta, and Kraken's from the same file) and says which words of the one on show no other
  has: Browse marks them and shows each reading's word on a press
  ([web/components/reading_differences.py](../../web/components/reading_differences.py) with
  `web/static/js/reading_differences.js`; [desktop/reading_differences.py](../../desktop/reading_differences.py)).
  [shared/image_scale.py](../../shared/image_scale.py) says how many millimetres a page's photograph
  covers (FGP's measurements in `fjms_enrichment.db`, joined through `nli_crossref.db`), where they were
  found reliable; Browse draws a scale bar and measures with it
  ([web/components/image_scale.py](../../web/components/image_scale.py) with `web/static/js/image_scale.js`).
  The same script serves each viewer of the Joins Lab, and keeps Compare's two images at one scale; on the desktop
  [desktop/joins_pair.py](../../desktop/joins_pair.py) does.
  On the desktop [desktop/image_scale.py](../../desktop/image_scale.py) attaches the bar to an image view (Browse, the
  Manuscript Viewer, the Joins Lab, the fullscreen window, All pages, the Reading Desk) and tells the tools the scale;
  [desktop/image_measure.py](../../desktop/image_measure.py) is the measuring tool, one at a time on a view
  (`ZoomableScrollArea.take_tool`). Their sums are the script's, in [shared/image_ruler.py](../../shared/image_ruler.py)
  and [shared/line_press.py](../../shared/line_press.py).
  [shared/line_spacing.py](../../shared/line_spacing.py) compares two manuscripts by how far apart their
  lines stand (FGP's measurements in `fjms_enrichment.db`, or the reader's own of their fragment, taken on the
  image), and [shared/same_book.py](../../shared/same_book.py) by their whole written area: the lab's marks, sorts and filter
  ([web/components/line_spacing.py](../../web/components/line_spacing.py)).
  What is known of a manuscript (`shared/manuscript_info.py`) is Browse's Info pane, filled by
  [web/pages/browse_info.py](../../web/pages/browse_info.py) and drawn by
  [web/components/info_pane.py](../../web/components/info_pane.py) with `web/static/js/browse_panes.js`;
  the desktop's is [desktop/info_pane.py](../../desktop/info_pane.py). A codex's table of contents is in both, from the
  record NLI gives, and each work's own record from one request to NLI's public catalogue, made once the pane is
  drawn ([shared/codex_contents.py](../../shared/codex_contents.py)).
  The Fragment Puzzle of both apps lays measured fragments at one scale
  ([shared/puzzle_true_size.py](../../shared/puzzle_true_size.py) has the sums;
  [web/components/puzzle_true_size.py](../../web/components/puzzle_true_size.py) with
  `web/static/js/puzzle_true_size.js`, which the canvas script calls at three points;
  [desktop/puzzle_true_size.py](../../desktop/puzzle_true_size.py); only the switch "Same
  scale" is saved with a puzzle).
  [shared/line_guides.py](../../shared/line_guides.py) says where a photograph's lines go on past the writing,
  for Compare's switch "Extend the lines" ([web/components/line_guides.py](../../web/components/line_guides.py),
  [desktop/joins_line_guides.py](../../desktop/joins_line_guides.py));
  the Puzzle's own is [shared/puzzle_line_guides.py](../../shared/puzzle_line_guides.py), drawn by
  [web/components/puzzle_line_guides.py](../../web/components/puzzle_line_guides.py) with
  `web/static/js/puzzle_line_guides.js` and by [desktop/puzzle_line_guides.py](../../desktop/puzzle_line_guides.py)
  ([desktop/puzzle_photos.py](../../desktop/puzzle_photos.py) asks for the sizes and the lines away from the window's
  thread). `tests/test_puzzle_sums_both_apps.py` holds the script and the Python to the same numbers.
  While Browse's measuring tool is on, a press on a line of writing measures the line, and the page is given in figures:
  [shared/line_measure.py](../../shared/line_measure.py) is the geometry alone (lines, columns, spacing, written
  area, from the outlines in `word_positions.db`), and [shared/fgp_writing.py](../../shared/fgp_writing.py) has
  FGP's own figures for a page without outlines
  ([web/components/line_measure.py](../../web/components/line_measure.py) with `web/static/js/line_measure.js`,
  which measures the height of the letters on the image).
  What fits in a gap is a tool of its own, and asks for no millimetres: [shared/gap_letters.py](../../shared/gap_letters.py)
  counts letters by the page's own hand (from the readings in `word_positions.db`, or from writing the reader marks), and
  ([web/components/gap_tool.py](../../web/components/gap_tool.py) with `web/static/js/gap_tool.js`) has the drag, the typed
  words (in a font of their own, `web/static/fonts/keter-aram-tsova/`) and the copies laid over the gap, which stay in the
  reader's browser. The script repeats the module's arithmetic;
  `tests/test_gap_tool_web.py` holds the two to the same numbers.
  On the desktop it is [desktop/gap_tool.py](../../desktop/gap_tool.py), in Browse, the Manuscript Viewer and the Joins Lab's
  own fragment, there without `IMAGE_SCALE_ENABLED` too; the script's geometry is in
  [shared/gap_tool.py](../../shared/gap_tool.py) (`tests/test_gap_tool_shared.py`), the font in
  `shared/fonts/keter-aram-tsova/`, and the copies in `gaps.json`. What it shares with Measure (the pointer, the keys, an
  image that keeps its size) is [desktop/image_tool.py](../../desktop/image_tool.py).
  What either tool says on the image is a tag, which hides the least writing, can be dragged and can be closed:
  [web/components/image_tag.py](../../web/components/image_tag.py) with `web/static/js/image_tag.js`, and
  [desktop/image_tag.py](../../desktop/image_tag.py) with the same sums in [shared/image_tag.py](../../shared/image_tag.py)
  (`tests/test_image_tag_shared.py`).
  [shared/bodleian_images.py](../../shared/bodleian_images.py) is the one client of the Bodleian's
  image host (GS-255): only the web server asks it, named, rate-capped and with a copy on disk;
  pages load `/api/bodleian_image/...` (`web/services.py::get_oxford_image_src`) and the desktop
  asks the website (`via_website`). A Bodleian address is only ever a link a person clicks.
  [shared/library_images.py](../../shared/library_images.py) gives the holding library's own image of a
  page (Cambridge, Manchester, Princeton, Penn, Oxford) for where NLI's does not load: the desktop's
  `ImageLoaderThread(url, instead)` asks it then, in the Joins Lab.
- **Desktop (`desktop/` and `genizah_app.py`).** The PyQt6 main window is `genizah_app.py`;
  dialogs, widgets, the result viewer, the update UI and telemetry live in `desktop/`
  ([desktop/telemetry.py](../../desktop/telemetry.py) classifies crash frames by source-file
  basename). Several desktop-only modules still sit at the repository root (see the root-file
  table below). The look is decided in [desktop/theme.py](../../desktop/theme.py): one
  stylesheet built from named colours and sizes, and the button roles (`set_role`: primary, danger,
  quiet), set on each role button and not on the application (an application stylesheet makes Qt
  size every spin box differently). The application's style is Fusion with check boxes and radio
  buttons that show in a dark window ([desktop/box_style.py](../../desktop/box_style.py)). A new
  button takes a role, not a style string of its own:
  [tests/test_desktop_stylesheet_ratchet.py](../../tests/test_desktop_stylesheet_ratchet.py) pins
  the number of `setStyleSheet` calls, which may fall and never rise.
  The text size is decided there too (`set_text_level`, `TEXT_STEPS`): one level, the application
  font, for the whole program; a widget whose size differs carries an offset from it
  (`follow_text_size`), never a `font-size` in a style string, which no level reaches. A drawn
  icon is sized to its button's text again at each level (`icons.set_icon`).
  Browse's controls are four lines over the text
  ([desktop/browse_bars.py](../../desktop/browse_bars.py)): the manuscript's card (two), the page bar and
  the head over the text; the image's bar is the image viewer's (`desktop/viewers.py`). Each control
  is beside what it acts on, none in a menu. A line with too little room shows some of its buttons as
  their icons, in an order it is given, and only then wraps whole groups
  ([desktop/bar_lines.py](../../desktop/bar_lines.py)); a new control takes the flat role. Browse's address is three hidden fields that every way of opening a manuscript writes and
  `browse_load` reads; what the reader types is in one box (`browse_bars.go`). A typed shelfmark is looked up
  in a thread, here and in the other boxes that take one
  ([desktop/shelfmark_lookup.py](../../desktop/shelfmark_lookup.py)).
  The Search tab's controls are one card of the same parts
  ([desktop/search_bars.py](../../desktop/search_bars.py)): the mode list keeps its place in every
  mode, and what is on stands as chips ([desktop/search_chips.py](../../desktop/search_chips.py)).
  What works on the results is on their own line
  ([desktop/search_results_line.py](../../desktop/search_results_line.py)); a passing message goes to
  the status bar (`search_results_line.tell`), never over the count. Where the table has no rows,
  [desktop/search_idle.py](../../desktop/search_idle.py) says what to do next, as
  [desktop/browse_idle.py](../../desktop/browse_idle.py) does in Browse with nothing open; both are a
  [desktop/start_page.py](../../desktop/start_page.py), which owns the reader's choice to hide what was
  searched or opened last. What a search added by
  itself is said in [desktop/search_hints.py](../../desktop/search_hints.py).
  Browse by Identification is [desktop/catalog_browse.py](../../desktop/catalog_browse.py): what narrows
  any list is on the card, what a manuscript is (domain, author, work) in the column, and what is said
  of the results on the line over them. The window keeps the filters; `show_filters` is the one
  place that shows them. The manuscripts, in three views, and the ones ticked are
  [desktop/catalog_list.py](../../desktop/catalog_list.py); what is done with them,
  [desktop/catalog_chosen.py](../../desktop/catalog_chosen.py), and their Excel file
  [desktop/catalog_excel.py](../../desktop/catalog_excel.py); going through them in the Manuscript
  Viewer, [desktop/catalog_window.py](../../desktop/catalog_window.py); the page it begins with,
  [desktop/catalog_start.py](../../desktop/catalog_start.py), whose choices both apps share
  ([shared/catalog_start.py](../../shared/catalog_start.py)) with their pictures, which come with the code
  (`shared/subject_pictures/`, written by `scripts/build_subject_pictures.py`). The text shown of a
  manuscript, there, in its Excel file and in the shelf picker's details, in both apps, is the one its page
  opens on, with whose it is ([shared/best_text.py](../../shared/best_text.py)). What it reads ahead at start-up is in
  [desktop/catalog_warmup.py](../../desktop/catalog_warmup.py).
  [desktop/all_pages.py](../../desktop/all_pages.py) is Browse's All pages: it reads the manuscript's
  pages, puts their images beside their text, each the one the page alone shows, and keeps the two
  panes at one page; every way out of the view calls its `close`.
  [desktop/print_page.py](../../desktop/print_page.py) is Print, over a preview.
  [desktop/reading_desk_bar.py](../../desktop/reading_desk_bar.py) is the Reading Desk's bar, in the
  place of the card and the page bar while the desk is open, and the way in to it; the desk's image
  side is `desktop/reading_desk_images.py` with `desktop/reading_desk_puzzles.py`, its text side
  `desktop/reading_desk_text.py`, whose lines carry the links to a manuscript and to its versions.
  [desktop/browse_toolbar.py](../../desktop/browse_toolbar.py) keeps Browse's page and volume lists
  (as wide as their rows; the volume list shortens its row where there is less room) and its record
  line (it wraps at its words; its small note is drawn again at each level).
  [desktop/edit_mode.py](../../desktop/edit_mode.py) ends edit mode when another text is drawn over
  the one being edited, in Browse and the Manuscript Viewer, asks before anything typed is dropped,
  and keeps their "Version" choosers to the page shown.
  [desktop/widgets/line_ends.py](../../desktop/widgets/line_ends.py) keeps the caret on the Hebrew
  line pointed at while a text is edited.
  Icons are the website's, drawn by [desktop/widgets/icons.py](../../desktop/widgets/icons.py) in
  the colour of the button's label: the tool drawings, and Material's outlined icons, whose
  outlines [scripts/extract_material_icons.py](../../scripts/extract_material_icons.py) copies
  from the font NiceGUI ships into [shared/material_icons.py](../../shared/material_icons.py).
  A new button takes one of those, not an emoji, and an entry in `EMOJI_OF`: Settings > Display >
  Icons picks these (Modern) or the emoji the buttons had before (Classic), painted by the same
  engine in the same place.
  The Search results table's look (the hits' ground, the selected row's tint, whole-word snippets,
  widths from the contents) is [desktop/result_table.py](../../desktop/result_table.py). The bars
  over the tabs (update, What's New, the usage-statistics question, the tip, the index line) are
  one widget, [desktop/widgets/info_bar.py](../../desktop/widgets/info_bar.py), with one look per
  kind (info, action needed, success) named in `theme.py`; all but the index line are shown one at
  a time ([desktop/notice_order.py](../../desktop/notice_order.py)).
- **What's New on the desktop.** [desktop/whats_new.py](../../desktop/whats_new.py) finds the version
  the user comes from and keeps their state (`config.pkl`, `whats_new_state`);
  [desktop/whats_new_tour.py](../../desktop/whats_new_tour.py) is the bar and the tour, which runs in
  the bar's row; [desktop/whats_new_window.py](../../desktop/whats_new_window.py) is the window.
  [desktop/show_me.py](../../desktop/show_me.py) opens the tab a control is in and rings it, for the
  tour and the startup tips; [desktop/tour_examples.py](../../desktop/tour_examples.py) opens the
  manuscript or the search a control waits for; [desktop/new_controls.py](../../desktop/new_controls.py)
  puts the dot on a new control. What there is to see, and when that is said, is shared with the website:
  "What's New since the reader's version", below.
- **Discovery (computed identifications, live beta).**
  [shared/discovery_service.py](../../shared/discovery_service.py) is the async chokepoint for
  every read; [shared/discovery_relation_matrix.py](../../shared/discovery_relation_matrix.py) is
  the only source of a rendered relation; [web/discovery_assets.py](../../web/discovery_assets.py)
  loads the sidecar fail-closed; the findings page is
  [web/pages/findings.py](../../web/pages/findings.py) and
  [web/components/discovery_links.py](../../web/components/discovery_links.py) is the one
  folio-correct link builder. Specs under `docs/specs/discovery-*.md`.
- **Passage matching (letter-level parallels).** The engine is `shared/passage_index.py`,
  `passage_search.py`, `passage_normalize.py`, `passage_policy.py`, wrapped by
  [shared/passage_parallels.py](../../shared/passage_parallels.py); the web loader is
  [web/passage_assets.py](../../web/passage_assets.py); the desktop side lives in
  `desktop/passage_*.py`. Algorithm: [docs/specs/passage-matching-algorithm.md](../specs/passage-matching-algorithm.md).
- **Fragment puzzle / joins.** `shared/puzzle_model.py`, `shared/puzzle_service.py`
  (`joins_data/joins.db`), `shared/puzzle_export.py`, `shared/puzzle_image_service.py`,
  `shared/puzzle_image_ids.py` (a saved fragment's NLI image found again after NLI renumbered
  its ids), `shared/background_removal.py`; web page `web/pages/puzzle.py`; desktop
  `desktop/puzzle.py`. Another library's image has another width in each app; the width a fragment was laid
  out on is kept with it (`PuzzleFragment.image_width`), and the app that opens it counts by that.
- **The desktop Joins Lab.** `desktop/join_workbench.py` (the window, the fragment at work, its known
  joins and what is kept between openings), `joins_start.py` (what it opens with), `joins_fragment_panel.py`
  and `joins_page_pane.py` (the fragment's side; a page's image and text, with the places of its words),
  `page_versions.py` (the "Version" list over that text, filled by the main window's own functions),
  `joins_find.py` (the three ways to search), `joins_fill_form.py` and `joins_search_form.py` (their forms),
  `joins_sentence.py` (what a form asks, in words and for the engine), `joins_measures.py` (the line spacing and
  the similar page as they are drawn; read and worded in [shared/lab_measures.py](../../shared/lab_measures.py)),
  `joins_pane.py` (running a search, the results and their filters), `joins_results.py` (drawing them),
  `joins_filters.py`, `joins_compare.py` (side by side; `joins_pair.py`, the two at one scale, `joins_line_guides.py`,
  their lines drawn on, and `image_turn.py`, the slider that turns an image), `measure_spacing.py` (the reader's own
  measurement of the fragment's line spacing), `joins_marks.py` (the words found in a text),
  `joins_workers.py` (its threads), `joins_parts.py` (its buttons and boxes). The engine is [shared/joins_lab.py](../../shared/joins_lab.py) and
  [shared/torn_lines.py](../../shared/torn_lines.py), for both apps.
- **The website's Browse by Identification.** `web/pages/catalog_browse.py` (the page, its filters and
  its address), `catalog_start.py` (what it opens with; the choices and their numbers are
  [shared/catalog_start.py](../../shared/catalog_start.py), for both apps), `catalog_filters.py` (the chips,
  the tree of domains, the line over the list), `catalog_rows.py` (the list's three looks, its boxes and the place in it),
  `catalog_row_menu.py` (the menu of a right click on one), `catalog_selection.py` (which are selected and
  in which list, kept for the tab), `catalog_chosen.py` (what is done with them) and `catalog_window.py` (Quick View going through the list:
  `search_results.py::open_advanced_dialog` with a `host`).
- **The website's Joins Lab.** `web/pages/joins_lab.py` (the page), `joins_ways.py`, `joins_fill.py`,
  `joins_sentence.py`, `joins_start.py`; `web/components/joins_fragment_panel.py`, `joins_builder.py`,
  `joins_simple.py`, `joins_live.py`, `candidate_cards.py`, `candidate_grid.py`, `compare_modal.py`.
  `shared/torn_lines.py` finds the other piece from the words at the tear, in the search workers.
- **The Community page, on the website and in the desktop.** What both follow is in `shared/community.py`
  (posts, corrected readings, notes, joins and published puzzles read into one model, and their order),
  `community_store.py` (every write, checked for rows that did not change), `community_words.py` and
  `community_notices.py`. The website: `web/community_feed.py` reads and keeps; `web/pages/community.py` (the front page),
  `community_post.py` (one post, one correction), `community_share.py` (the form), `community_parts.py`;
  `web/components/readers_line.py` names a manuscript's posts on Browse. What is new for one reader:
  `web/community_notices.py`, shown in the account menu (`web/components/user_menu.py`) and under Mine;
  what they have seen is kept with the session, not in the database. Every tool's way in is the comment
  window (`web/components/comment_dialog.py`): a comment, a question or a finding. What a correction changed:
  `shared/text_changes.py`, drawn by `web/components/changed_words.py`. The desktop:
  `desktop/community_tab.py` (the list and its rows), `community_panes.py` (one item, opened beside it),
  `community_manuscript.py` (its manuscript: text, info or image),
  `community_parts.py`, `community_pictures.py`, `community_actions.py` (writes, off the UI thread),
  `community_refresh.py` (reads off the UI thread, and what was read last, for a start without a connection)
  and `community_share.py` (Comment or ask, and the form of a post). `desktop/corrections_ui.py` holds the
  sign-in window and a manuscript's own windows: its corrections, comments and joins.
- **What's New since the reader's version.** Both apps share the changes that can be pointed at
  ([shared/whats_new_stops.py](../../shared/whats_new_stops.py)) and the rules of what to show and when
  ([shared/whats_new_tour.py](../../shared/whats_new_tour.py)); every version's notes are
  `shared/whats_new_history.py`. The website's side is [web/whats_new.py](../../web/whats_new.py): which
  data this server serves, the reader's state (one key of the visitor's storage, and a copy in
  the browser's own storage, which outlives the 14-day session), and what a page view does with
  them. `web/components/whats_new_sign.py` draws the sign (the home page's line, the header's button, the
  dot), `web/pages/whats_new.py` the page `/whats-new?since=X.Y.Z`. The tour is an address
  (`?tour=<key>&since=X.Y.Z`; `&all=1`, a card's "Show me", for all that is new and not a tour's
  worth): only such a page gets the steps and the script
  (`web/components/whats_new_tour.py`, `web/static/js/whats_new_tour.js`; minimized, its tab is on every
  page of that browser tab, `whats_new_tab.js`), and what it does by
  itself is neither restored nor saved, until the reader does something on it
  (`web/safe_storage.py::keep_on_page`). A stop's control carries `data-tour="<key>"`; one that is
  shown only after a menu is opened has `data-tour-opener` on the button that opens it.
  For a month after its release a new button or switch also has an amber dot, until the reader uses it: a stop's
  `mark` names it, [shared/new_controls.py](../../shared/new_controls.py) has the rule,
  [web/new_controls.py](../../web/new_controls.py) and `desktop/new_controls.py` draw it.
- **Visual Atlas** ([web/atlas_assets.py](../../web/atlas_assets.py), `web/pages/atlas.py`,
  bake-time tests under `tests/atlas_bake/`), the **browser extension** (`extension/`), the
  **public Search API** ([web/search_api.py](../../web/search_api.py),
  [docs/SEARCH_API.md](../SEARCH_API.md)) and the **research skill**
  (`skills/cairo-genizah-research/`, a published contract -- see
  [decision 0006](../decisions/0006-scripts-namespace-and-skill-collision.md)).

## Where code lives, and the rules that keep it there

| Directory | Holds | Rule |
|---|---|---|
| `shared/` | code both apps use | imports neither PyQt6 nor NiceGUI, and never `genizah_core`/`genizah_app` at module level |
| `desktop/` | PyQt6 code | never imports `genizah_app` at module level |
| `web/` | the NiceGUI app and its FastAPI routes | per-user state only through `web/safe_storage.py` |
| `scripts/` | tooling and data pipelines (flat namespace package) | never imported by `shared/` (one known exception: `scripts/discovery_ids.py`) |
| `tests/` | flat, one file per concern, plus lane subdirectories | stays flat ([decision 0007](../decisions/0007-tests-stay-flat.md)) |
| root | entry points, build inputs, the facade, data assets `Config`/the spec resolve there | nothing else new goes to the root |

The rules are enforced by tests, not by convention. One row per guard:

| Guard | What it fails on |
|---|---|
| [tests/test_no_back_edges_core.py](../../tests/test_no_back_edges_core.py) (GUARD-01) | a registered `shared/` module importing `genizah_core` at module level (lazy, in-function imports are allowed) |
| [tests/test_no_back_edges_desktop.py](../../tests/test_no_back_edges_desktop.py) (GUARD-04) | a registered `desktop/` module importing `genizah_app` at module level |
| [tests/test_no_back_edges_discovery.py](../../tests/test_no_back_edges_discovery.py) | the discovery service layer importing `web`, `nicegui` or `fastapi` |
| [tests/test_seed016_layering_executor.py](../../tests/test_seed016_layering_executor.py) | any `shared/*.py` reaching into `web/` outside a `TYPE_CHECKING` block, and the browse/parallels services touching `web` at call time |
| [tests/test_dependencies_declared.py](../../tests/test_dependencies_declared.py) | a third-party import in `shared/`, `web/` or `desktop/` that is pinned in none of the `requirements*.txt` files or `requirements-lock.txt` (try/except-ImportError and `TYPE_CHECKING` imports are exempt) |
| [tests/test_web_requirements_complete.py](../../tests/test_web_requirements_complete.py) | an import the web app can reach (from `web/`, `build_index.py` and `scripts/verify_*_sidecar.py`, followed through first-party modules, lazy imports included) that `requirements-web.txt` -- what the server installs -- does not install; and the desktop stack in that set. Also run by CI's `web-requirements` job in an environment built from that file alone |
| [tests/test_desktop_requirements_complete.py](../../tests/test_desktop_requirements_complete.py) | the same for `desktop/` and `genizah_app.py` against `requirements-desktop.txt`, and the web server in that set |
| [tests/test_genizah_core_facade.py](../../tests/test_genizah_core_facade.py) | a facade name that is not the identical object from its `shared/` module |
| [tests/test_export_utils_shim.py](../../tests/test_export_utils_shim.py) | the root `shared_export_utils` shim drifting from `shared/export_utils.py` |
| [tests/test_no_raw_storage_access.py](../../tests/test_no_raw_storage_access.py) | raw `app.storage.user` access in `web/` outside the allowlist |
| [tests/test_sys_id_patterns.py](../../tests/test_sys_id_patterns.py) | a hand-rolled sys_id regex anywhere in tracked Python, outside `shared/sys_id_patterns.py` itself and any line carrying an annotated `sys-id-pattern-exempt:` opt-out |
| [tests/test_size_ratchet.py](../../tests/test_size_ratchet.py) | `genizah_app.py`, `GenizahGUI` or a large web page factory growing past its ceiling, or shrinking more than 100 lines under it without the ceiling being lowered: new logic goes in a module of its own, and a raise is made in the same PR, with a reason |
| [tests/conftest.py](../../tests/conftest.py) (`_pin_root_scripts_namespace`) | not a test but the pin that keeps `scripts` bound to the root namespace package |

The two back-edge guards are **registries**: a new `shared/` or `desktop/` module must be added to
their lists. Forgetting is no longer silent: each guard file also asserts that its registry covers
every tracked `*.py` under its directory (and has no stale entries), so an unregistered module
fails that test until it is added -- and a registered module with a real module-level back-edge
fails the per-module test. Every `desktop/` and `shared/` file is registered now.

## The permanent facade

`genizah_core.py` re-exports names from `shared/` modules and asserts identity
(`genizah_core.X is shared.Y.X`) in [tests/test_genizah_core_facade.py](../../tests/test_genizah_core_facade.py).
It is never removed. New code imports from `shared.*` directly. Grep `shared/` and `desktop/`,
not the old god-files: the search, metadata, variants, responsa and engines are in `shared/*.py`,
and desktop dialogs, widgets and the update UI in `desktop/*.py` (v8.3.0 decomposition).

## Who owns which state

Details, one row per artifact, in [DATA_LIFECYCLE.md](DATA_LIFECYCLE.md). The shape:

- **`Config` decides the desktop's paths** ([shared/config.py](../../shared/config.py)).
  `BASE_DIR` is the repository root when running from source and the executable's directory when
  frozen; `INTERNAL_DIR` is where bundled resources are read (`_internal/` next to the EXE, or
  `_MEIPASS`). The transcription inputs `Transcriptions.txt` / `AllGenizah_OLD.txt` are expected
  in `BASE_DIR` (next to the executable; at the checkout root on the server). `INDEX_DIR` is
  chosen at start-up -- the folder `GENIZAH_INDEX_DIR` names wins when it is set (`build_index.py
  --index-dir` sets it); otherwise a portable `Genizah_Index/` under `BASE_DIR` if it exists;
  otherwise the legacy `~\Genizah_Tantivy_Index` if it exists and
  `%LOCALAPPDATA%\GenizahSearchPro\Index` does not; otherwise that AppData path (and the
  portable path again if creating the chosen directory fails, unless `GENIZAH_INDEX_DIR` named
  it) -- and it is a **container**, not an index: the main
  Tantivy index is `INDEX_DIR/tantivy_db/`, the Lab index `INDEX_DIR/lab_index/`, and every piece
  of **mutable personal state** hangs off the same directory: the My Library side-indexes
  (`LocalIndex/`, `LocalLabIndex/`), the desktop's own passage index, `config.pkl`,
  `session.json`, `search_history.json`, `lang.pkl`, `lists.pkl`, `browse_map.pkl`, the lab
  settings, caches and logs. Reports go to `Documents\GenizahSearchPro\Reports`, falling back to
  `INDEX_DIR/Reports` when that is not writable. Two things live elsewhere: the desktop Supabase
  session under `~/.genizah_corrections/` and the saved password in the OS keyring.
- **Every path under the desktop's data folder** -- the AppData `INDEX_DIR`, the downloaded
  `data\`, `cache\puzzle\` and the per-user `joins_data\` -- and under the base folder
  `%LOCALAPPDATA%\GenizahSearchPro` (`update-floor.json`, the pointer `location.txt`, the move
  journal) comes from [shared/data_location.py](../../shared/data_location.py); no other module
  reads `LOCALAPPDATA` (`tests/test_data_location.py`). The data folder is the base folder unless
  the user moved it to another drive ([decision 0014](../decisions/0014-data-location.md)): the
  pointer names it, a marker inside it names the copy, and only the program run as itself reads the
  pointer. Before anything is opened, the start gate
  ([desktop/data_location_gate.py](../../desktop/data_location_gate.py)) checks that the folder
  holds the right copy and runs or resumes a move
  ([desktop/data_move.py](../../desktop/data_move.py)); the folder checks are
  [desktop/data_location_pick.py](../../desktop/data_location_pick.py), and the questions that ask
  for a move [desktop/data_move_ask.py](../../desktop/data_move_ask.py).
- **Eight `shared/*_service.py` modules find their own root** by walking up until they see
  `libraries.csv` (after checking a `%LOCALAPPDATA%\GenizahSearchPro\data\...` override). None of
  the sidecar databases is a `Config` attribute. That is why the root data assets stay where they
  are ([decision 0008](../decisions/0008-root-assets-stay.md)) until the finders are consolidated.
- **The web server** runs from source, so `BASE_DIR` is its checkout; it reads the same sidecars
  and builds its Tantivy indexes in place under `Genizah_Index/`. Its letter-level passage index
  is **not** the desktop's: it lives at the repo-root `passage_index/current/`, resolved by a
  module-private default in [web/passage_assets.py](../../web/passage_assets.py) that the
  environment variable `GENIZAH_PASSAGE_DATA_DIR` overrides (read once at import); the discovery
  and atlas assets resolve the same way (`GENIZAH_DISCOVERY_DATA_DIR` for discovery). Per-user
  state is NiceGUI storage behind `web/safe_storage.py`; saved joins go to `joins_data/joins.db`.
  Sidecar databases and the baked discovery/atlas assets are copied to the server by deploy
  scripts kept in the private repository. The order of data and code is per sidecar: a refresh
  that adds or removes a column goes code-first, because the running code would otherwise meet a
  value it has never seen. The PGP deploy enforces that order: it refuses to upload until the
  running service has the commit the sidecar was built from (the build stamps it into the
  database's `meta`, and `deploy.sh` records the running revision once the restarted service
  answers `GET /healthz`, [web/health.py](../../web/health.py)); for the others the order is a
  rule their deploy script states. The passage index is a separate
  exception -- code first, then `scripts/build_passage_index.py` builds it **on the server**
  against the corpus already served there, never uploaded. `deploy.sh` itself has no data step
  (the deployment guide is kept in the private repository).
- **Gitignored top-level directories that code resolves at runtime** -- and that a clean clone
  therefore lacks: `Genizah_Index/`, `passage_index/`, `discovery_data/`, `atlas_data/`,
  `nli_data/`, `fgp_data/`, `joins_data/`, `discovery_builds/`, plus the gitignored files inside
  `pgp_data/` and `fist_data/`. They are not in the tracked-directory table below by design; each
  has a row in [DATA_LIFECYCLE.md](DATA_LIFECYCLE.md).
- **The desktop installer** bundles what the spec's `datas` list names plus the import graph:
  the program and its core files (`libraries.csv`, `oxford_full_db.json`, `ie_volume_map.json`,
  `Help.html`, `icon.ico`, `shared/`), all tracked. The research databases and the search index
  reach the desktop only through the signed data list
  ([decision 0013](../decisions/0013-thin-installer.md)): `scripts/check_thin_bundle.py` refuses a
  build until two keys and a floor are pinned (`--source`, run by the spec) and a built tree that
  holds research data (`--dist`, run by `build_app.bat` and the installer script); the data's gates
  run where it is published (`scripts/build_data_manifest.py`). An upgrade leaves the copies an
  earlier installer bundled in the program folder; the uninstaller offers, default No, to delete
  what the program downloaded for the user running it. A computer that cannot reach GitHub gets the
  same signed list and parts as an offline data pack (`scripts/build_offline_pack.py`, the
  prerelease `offline-<seq>`): "From a folder or zip file..." in the Data Manager, "No internet on
  this computer?" in the first-run window, or pack files put beside Setup, which copies them into
  `{app}\data-packs\` and the first start installs without a click. The import is [shared/offline_pack.py](../../shared/offline_pack.py)
  and [desktop/offline_pack.py](../../desktop/offline_pack.py): the network path's verification
  (`data_manifest.accept_envelope`) and the download's own runs, reading the pack's files.
- **Supabase** holds the community data, and hosts the PGP reference tables that
  `scripts/export_pgp_sidecar.py` turns into `pgp_data/pgp.db`; the apps read PGP from the sidecar
  at runtime, never from Supabase ([docs/guides/SUPABASE_GUIDE.md](../guides/SUPABASE_GUIDE.md)).
- **Secrets** (`.env`, `web/_secrets/`) are gitignored.

## Feature flags are ANDed with readiness

Every surface behind an **asset-backed** flag (`DISCOVERY_ENABLED`, `ATLAS_PREVIEW_ENABLED`,
`PASSAGE_PARALLELS_ENABLED`, `PASSAGE_MULTI_WITNESS_ENABLED`) calls one predicate that ANDs its
flag with a fail-closed check of its data: `discovery_available()`, `passage_available()`,
`atlas_preview_available()`. A flag alone is never proof such a feature is live
([decision 0004](../decisions/0004-flag-and-readiness.md)); plain toggles with no data behind
them (`WEB_PUZZLE_ENABLED`, `IDENTIFICATION_REVIEWS_ENABLED`, `MIDRASH_MSS_LINKS_ENABLED`) are read directly.
`MANUSCRIPT_INDEXING_ENABLED` is ANDed the same way, with credits instead of data: a plain
manuscript page is indexed only when every source it shows is credited on it, and none is
excluded (`web/manuscript_indexing.py`). `GOOGLEBOT_DAILY_EXEMPT_ENABLED` is ANDed with Google's
published Googlebot ranges, fetched by a thread and never by a request: without a current list
nobody is exempt from the plain pages' daily budgets, nor from the whole-text page's per-minute
browse limiter (`web/verified_googlebot.py`). One deliberate
exception: the browse connections panel's *existence* follows the flag alone so that a
flag-ON/sidecar-missing window shows a "temporarily unavailable" panel instead of none
(`web/pages/browse_enrichment.py`, pinned by `tests/test_discovery_panel_browse_wiring.py`). The flag table
with defaults is in `CLAUDE.md`; every variable is in
[docs/guides/ENV_VARS.md](../guides/ENV_VARS.md).

## Which document is authoritative for what

Two classes ([decision 0005](../decisions/0005-document-classes.md)):

| Class | Lives in | Rule |
|---|---|---|
| Current architecture | `docs/architecture/`, `docs/guides/`, `docs/specs/` pages marked current | authoritative; kept current by the doc gates |
| Planning records and archived history | the private repository, outside this tree | not linked from tracked docs |

The open-issues tracker is [docs/OPEN_ISSUES.md](../OPEN_ISSUES.md), with
[docs/BACKLOG.md](../BACKLOG.md) for what is not a defect and
[docs/ISSUE_DETAILS.md](../ISSUE_DETAILS.md) for each row's full text (closed items move to
`docs/archive/OPEN_ISSUES_ARCHIVE.md`; `scripts/open_issues_model.py` defines the form); release history is [CHANGELOG.md](../../CHANGELOG.md);
the instruction files for agents are `AGENTS.md` (commands and layout rules), `CLAUDE.md`
(project context), `CONTRIBUTING.md` and `.cursorrules`, kept consistent with each other by the
doc gates.

## Decision table: every tracked top-level directory

| Directory | What it is | Decision |
|---|---|---|
| `.claude/` | Claude Code settings | stays; tool-specific |
| `.github/` | CI workflow ([.github/workflows/ci.yml](../../.github/workflows/ci.yml)) | fixed by GitHub |
| `data/` | the v0.8 repair manifest and few-shot prompt files | stays; **not bundled** by the spec (the frozen app never sees `data/`) |
| `desktop/` | PyQt6 modules | grows: desktop-only root modules are proposed to move here |
| `docs/` | documentation, by class | `architecture/` and `decisions/` added 2026-09-18 |
| `eval/` | evaluation data only: the Megillat Antiochus deck, aliases, query and graded runs (the scripts that read them live in `scripts/`) | stays |
| `extension/` | browser extension sources and its build script | stays |
| `fist_data/` | FJMS sidecar databases (gitignored) plus the tracked synthetic manifest | stays; DBs are provisioned, not committed |
| `integrations/` | the MCP server's client packages and checks (`mcp/`); the `/api/chatgpt` facade's OpenAPI schema, its builder and the privacy page (`chatgpt/`) | stays; the schema is served at `/api/chatgpt/openapi.json`, the privacy page at `/ai/privacy` |
| `migrations/` | Supabase SQL migrations | stays; a `supabase/` regrouping with `supabase_setup.sql` has been proposed but not done |
| `pgp_data/` | PGP sidecar (`pgp.db`, gitignored); its import reports are kept in the private repository | stays |
| `reports/` | where data pipelines write their CSV/TXT evidence (ignored); the one tracked file is read at runtime (`leading_zero_collisions.csv`) and one is written at start-up (`cudl_alias_collisions.csv`, untracked) | stays; the four phase-84 leftovers were moved to `docs/archive/reports/phase84/`, and the reports kept from earlier runs to the private repository at the same paths (2026-12-06) |
| `scripts/` | tooling, flat namespace package | stays flat; a regrouping has been proposed but not done. `scripts/lane_plugin/` holds the runner's pytest plugin and the folder-removal helper both share, apart so that putting it on PYTHONPATH exposes nothing else |
| `shared/` | code both apps use | grows: cross-app root modules are proposed to move here |
| `skills/` | the published research skill | **frozen in place** (published contract, CI-exercised, namespace pin) |
| `tests/` | the suite, flat plus lane subdirectories | stays flat |
| `verification/` | 2026-04 accessibility verification scripts and the screenshots they emit; nothing read them | moved to `docs/archive/verification-2026-04-a11y/`; the directory no longer exists |
| `web/` | the NiceGUI app | stays |

## Decision table: every tracked root file

Root is for entry points, build inputs, the facade, the instruction files, and the data assets
that `Config` or the spec resolve there. Everything else has a reason or a plan.

**Entry points and the facade**

| File | Decision |
|---|---|
| `genizah_app.py` | desktop entry point; stays (further extractions have been proposed but not done) |
| `genizah_core.py` | permanent facade; stays |
| `build_index.py` | index builder invoked by the admin guide and `scripts/rebuild_index.sh`; stays |
| `version.py` | version source of truth, rewritten by `scripts/bump_version.py`; stays |
| `shared_export_utils.py` | compatibility shim over `shared/export_utils.py`; stays while call sites use it |

**Modules moved out of the root, into `desktop/` or `shared/`.** **None of the old root-level names
resolves any more.** [tests/test_no_root_alias_stubs.py](../../tests/test_no_root_alias_stubs.py) pins
that each old root path is gone, that the real module is where the table says, and that **no tracked
file imports a moved module by its old name**; `GenizahSearchPro.exe --self-test-imports` proves every
new dotted name resolves inside the frozen app.

Moved into `desktop/`: [`desktop/column_filter_dialog.py`](../../desktop/column_filter_dialog.py),
[`desktop/gui_threads.py`](../../desktop/gui_threads.py),
[`desktop/corrections_ui.py`](../../desktop/corrections_ui.py),
[`desktop/corrections_client.py`](../../desktop/corrections_client.py),
[`desktop/supabase_corrections_client.py`](../../desktop/supabase_corrections_client.py),
[`desktop/filter_text_dialog.py`](../../desktop/filter_text_dialog.py),
[`desktop/list_filter_dialog.py`](../../desktop/list_filter_dialog.py).

Moved into `shared/`: [`shared/sefaria_utils.py`](../../shared/sefaria_utils.py),
[`shared/pgp_tag_translations.py`](../../shared/pgp_tag_translations.py),
[`shared/unified_variants.py`](../../shared/unified_variants.py) (generated by
[scripts/generate_unified_variants.py](../../scripts/generate_unified_variants.py)),
[`shared/lists_sync.py`](../../shared/lists_sync.py), whose logger is named after the module -- so
`tests/test_local_namespace_no_lists_leak.py` filters `caplog` on `shared.lists_sync` -- and
[`shared/genizah_translations.py`](../../shared/genizah_translations.py), the Hebrew/English string
table, with 47 import statements across 30 files plus 15 tests that read it by path, 12 of those by a
path string a grep for imports would never have found. Three of the path readers are CWD-relative
(`open('shared/genizah_translations.py')`), which works only because every runner invokes pytest from
the repository root. It is the one `shared/` module that imports a root module -- `from version import
APP_VERSION`, the same line `desktop/telemetry.py` and `web/main.py` already use. The
dev-server CLI moved to [`scripts/server.py`](../../scripts/server.py); its repository-root anchor
climbs one level further than a root script would, since it `chdir`s there
before launching `python -m web.main`.

No root Python module is waiting to move. What is left at the root is the two entry points, the
permanent facade, the version file, the index builder and the export shim -- each with its reason in
the table above.

**No compatibility alias stubs remain.** Each moved module briefly left a four-line alias stub at its
old path -- a docstring plus three lines rebinding its own `sys.modules` entry to the real module --
while its consumers were rewritten; `genizah_translations.py` never had one, because its consumers
were rewritten in the same move. All the stubs have since been deleted, once nothing in the repo named
the old module. Two consequences worth knowing:
[tests/test_dependencies_declared.py](../../tests/test_dependencies_declared.py) exempts root basenames
from its third-party check, so those moved names no longer carry that exemption; and an
unrewritten import is now a hard `ImportError` rather than a silent second route to the same module --
except in the one place that swallows it, an `except ImportError`
([desktop/corrections_client.py](../../desktop/corrections_client.py) imports
`desktop.supabase_corrections_client` and on failure downgrades to the REST client),
which is why the static sweep in
[tests/test_no_root_alias_stubs.py](../../tests/test_no_root_alias_stubs.py) outlived the stubs.

**Build inputs** -- stay: `GenizahSearchPro.spec`, `build_app.bat`, `CompileScriptGenizah.iss`,
`version_info.txt`, `icon.ico`, `requirements.txt` (includes the next two),
`requirements-web.txt` (what the server installs), `requirements-desktop.txt` (the installer's
build environment), `requirements-base.txt` (included by both), `requirements-lock.txt` (the one
place versions are pinned, applied as `-c`), `requirements-atlas-bake.txt`, `pyproject.toml`, `ruff.toml`; and `ANTIVIRUS_INFO.txt`, the
bilingual note for users whose antivirus flags the installer, linked from the README's download
section (it is not in the installer itself).

**Data assets resolved at the root** -- stay ([decision 0008](../decisions/0008-root-assets-stay.md)):
`libraries.csv`, `oxford_full_db.json`, `ie_volume_map.json`, `Help.html`,
`cambridge_genizah.json` (a build-time input of `nli_crossref.db`). `bodleian_master_index.csv`,
which no code read, was removed on 2026-12-10. The one-off reports once kept at the root -- `char_merges_report.xlsx` (the input of
the generated `shared/unified_variants.py`) and `fist_gap_rows.csv`, `fist_gap_manifest.txt`,
`fist_gap_ambiguous_titles.txt` -- are kept in the private repository at the same paths and
gitignored here; their readers find them through `scripts/private_repo.py`.

**Operations** -- `deploy.sh` runs on the server and stays (the trigger that runs it over ssh,
and the sidecar deploy scripts, are kept in the private repository). `deploy.sh` installs the commit's `requirements-web.txt`
before the checkout, runs checkout and restart as one process of its own, and records
`.deployed_revision` only once `GET /healthz` answers ok; its exit codes (4: restarted but not
healthy) are listed at its top and its behaviour pinned by `tests/test_deploy_pinned.py`;
`supabase_setup.sql` stays until the `supabase/` regrouping; `.env.production.example` documents
the server's variables.

**Instruction files and repository metadata** -- stay: `README.md`, `CHANGELOG.md`, `CLAUDE.md`,
`AGENTS.md`, `CONTRIBUTING.md`, `SECURITY.md`, `.cursorrules`, `LICENSE`, `.gitignore`, `.gitattributes`.

**Archived** (moved under `docs/archive/`, nothing deleted):
`start_servers.sh` (launches the removed backend process), `web_pilot.py` (unreferenced),
`image.png` (not the site's OG image, which is `web/static/og-image.png`), `char_merges_all.xlsx`
and `char_merges_filtered.xlsx` (intermediate outputs of the character-merge analysis; the report
itself is in the private repository).

## What is deliberately not decided here

Sub-packages inside `shared/`, a `scripts/` regrouping, extractions from `genizah_app.py`, the
consolidation of the eight root finders, and a `src/` layout are open items recorded in
[docs/OPEN_ISSUES.md](../OPEN_ISSUES.md). The module moves above are still under review.
