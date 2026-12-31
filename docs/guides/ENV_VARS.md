# Environment Variables Reference

> **This is the single source of truth for every environment variable in
> GenizahSearch.**
>
> `CLAUDE.md` keeps only the flags that decide whether a surface is reachable
> at all, because those change what an agent does. Everything else -- tuning
> knobs, timeouts, budgets, resilience settings -- is here.

---

## Environment Variables

```
SUPABASE_URL=https://xxxxx.supabase.co
SUPABASE_ANON_KEY=eyJ...
GENIZAH_STORAGE_SECRET=<random, 32+ characters>   # web-only, REQUIRED everywhere (production and local dev). Signs the NiceGUI session cookie. web/main.py's startup block (web/session_hardening.py::resolve_storage_secret) refuses to start when it is unset, blank or shorter than 32 characters -- there is no fallback, so set it on the server BEFORE deploying code that needs it. Generate: python -c "import secrets; print(secrets.token_urlsafe(32))". Changing it signs every web user out once and orphans the old .nicegui/storage-user-*.json files (the 90-day startup prune removes them). Never logged or printed.
POSTHOG_API_KEY=phc_xxxxx (optional - enables PostHog analytics)
WEB_PUZZLE_ENABLED=true (default: true)
ATLAS_PREVIEW_ENABLED=false   # web-only. Default OFF — gates the Visual Atlas Preview beta: the /atlas page, its /atlas-data/* routes, and the nav link. The flag is necessary but NOT sufficient: web/atlas_assets.py::atlas_preview_available() ANDs it with the baked-asset readiness (manifest + plain .bin loaded at startup from repo-root atlas_data/, OUTSIDE web/static/), so a flag-ON/asset-missing window still hides cleanly. Set to 1/true to enable in the beta env.
DISCOVERY_ENABLED=false   # web-only. Default OFF at the code level, but **set to 1/true in production since 2026-08-08** — /computed-identifications and the browse-page connections panel are publicly live there. Local/dev checkouts stay OFF unless set explicitly. The flag is necessary but NOT sufficient: web/discovery_assets.py::discovery_available() ANDs it with the discovery.db sidecar's startup-loaded readiness (versioned, fail-closed: exact manifest asset_basename, content-hash match, PRAGMA integrity_check, schema_version reject-incompatible, release-contract row counts, required meta/tables, frozen enum vocab) — a flag-ON/sidecar-missing-or-corrupt window still hides cleanly.
DISCOVERY_FINDINGS_COUNT_MAX=0   # web-only. Default 0 = OFF: the corpus-wide findings page reports its EXACT total. Above 0, the counting query stops at the cap and the envelope reports total=cap with meta.approximate_total=True — a capped total reported as exact is a correctness defect, not a tuning choice. Findings page ONLY: the connections-panel work-expansion total is exact by contract and deliberately has NO equivalent knob — its honest degradation there is `timeout`, not a truncated number. Read live in shared/discovery_service.py; full rationale in docs/specs/discovery-budgets.md.
DISCOVERY_MAX_CONCURRENT_BROWSE_QUERIES=24   # web-only. The BROWSE-path bounded-concurrency budget, separate from the heavy one (DISCOVERY_MAX_CONCURRENT_QUERIES=4). The two numbers MUST differ (a cold panel load issues 3 reads concurrently plus a fourth, so the heavy cap of 4 would put the second simultaneous visitor into `busy`), and each budget has its OWN ThreadPoolExecutor sized to it -- two semaphores over one pool are two names for one budget. Full rationale, including why the heavy semaphore never applied to the browse path at all: docs/specs/discovery-budgets.md SS2/SS3.
DISCOVERY_MAX_CONCURRENT_EXPORT_QUERIES=2   # web-only. The THIRD concurrency budget, for the findings xlsx export, with its OWN ThreadPoolExecutor sized to it (two semaphores over one pool are two names for one budget). Separate from the heavy cap of 4 because an export holds its slot for a whole-corpus walk, not one query: measured 28,635 rows in 52.9 s on the default view. The export is UNCAPPED IN ROWS (2026-08-20 decision) and bounded on every other axis instead.
DISCOVERY_EXPORT_TIMEOUT=300.0   # web-only. Whole-build timeout for the export walk. Its honest failure is a 504, NEVER a short file: a truncated workbook is indistinguishable from a small result set once downloaded.
DISCOVERY_EXPORT_EXCERPT_CHUNK=500   # web-only. Ids per `IN (...)` batch in the export's excerpt read, replacing the per-identification read (1 query/row would be 28,635 serialized SQLite round trips on a single-uvicorn-worker box). Same fix shape as the citation-range fix (10,478 ms -> 97 ms).
GENIZAH_PUBLIC_BASE_URL=https://genizahsearch.com   # web-only. The canonical origin baked into links inside an exported workbook. Deliberately NOT `request.base_url`: that derives from the client-controlled Host header, so a crafted request would put attacker-chosen origins into every link of a file that otherwise looks like ours and carries our provenance sheet — and a downloaded file outlives the request that made it. A non-http(s) value logs a warning and falls back to RELATIVE links (less convenient, never wrong).
GENIZAH_DISCOVERY_DATA_DIR=/path/to/dir   # dev/CI-only. Overrides the directory web/discovery_assets.py reads the discovery sidecar + manifest.json from (default: repo-root discovery_data/). Read ONCE at import, never per request. Exists because discovery_data/ is gitignored, so a checkout or CI runner has no sidecar and the findings page would clean-hide: a browser check of that page (kept in the private repository) materializes the SYNTHETIC fixture sidecar into a temp dir (scripts/ci_materialize_discovery_fixture.py) and points this at it. Widens no trust boundary — it selects WHICH directory is read; the loader still applies its full fail-closed contract (exact manifest asset_basename, content hash, PRAGMA integrity_check, schema_version, `public` audience gate, required tables/columns/meta keys, release-contract row counts, frozen enum vocab). Deliberately NOT used to repoint the repo's real discovery_data/manifest.json, through which the loader resolves the real artifact. Leave unset in production.
DISCOVERY_FINDINGS_PAGE_SIZE_DEFAULT=50   # web-only. Default page size for /computed-identifications, clamped below the page-size max. Read in web/pages/findings.py + shared/discovery_service.py.
IDENTIFICATION_REVIEWS_ENABLED=true   # web-only (2026-08-13, beta). Default ON — gates the community identification-reviews feature (a reader submits a relation verdict on a computed identification; admins moderate before publication). Writes go only through Supabase SECURITY DEFINER RPCs, never a direct table write. Read live in web/identification_reviews.py::reviews_enabled(). Kill-switch: 0/false/no/off.
DISCOVERY_BROWSE_LRU_MAX_ENTRIES=...   # dev/bench-only. Read by scripts/ benchmarking, not by the web app.
FGP_TRANSCRIPTIONS_ENABLED=true   # shared (both apps): show FGP transcriptions as a distinct, selectable source in the version chooser. Default ON (2026-06-22 go-live) — surfaces wherever the gitignored fgp_data/fgp_transcriptions.db is present; graceful no-op when the DB is absent. Kill-switch: set to 0/false/no/off. Read live in shared/fgp_service.py.
WEB_FGP_ENABLED=...               # optional web-only override of the above (web/feature_flags.py::web_fgp_enabled); defaults to FGP_TRANSCRIPTIONS_ENABLED (ON). Disable on web only with WEB_FGP_ENABLED=0.
BLAU_DICTIONARY_ENABLED=true      # shared: Blau's dictionary on /browse (click a word; several selected or typed words are the expression search, in order with a gap of 0-5 words, shared with Friedman's through shared/ja_expression.py; shared/blau_service.py). Default ON — but necessary, not sufficient: the companion shows only where blau_data/blau.db is present AND passed the service's checks at startup (schema and normalizer versions, the credit line, the lookup index, the row count, quick_check; a 1.1.0 file also its tokens table, index, count and keying version); otherwise the page is what it was before. A 1.0.0 file (before the tokens table) is served without the expression search: the code goes to the server first, the rebuilt file after it. Kill-switch: 0/false/no/off, read live. `editors`: served only to a signed-in editor or admin (a preview before release; shared/dictionary_switch.py) -- /browse, the ? card and Help show it to them, What's New and everyone else do not.
LANE_DICTIONARY_ENABLED=true      # shared: Lane's Arabic-English Lexicon, its own tab in the /browse dictionary panel beside Blau's (shared/arabic_service.py). Default ON — but necessary, not sufficient: it shows only where arabic_data/arabic.db is present AND passed the service's checks at startup (schema and normalizer versions, the Perseus credit line, the lookup indexes, the row counts, quick_check). The panel is on the page when Lane or Blau is served; a dictionary not served has no tab. Kill-switch: 0/false/no/off, read live (each lookup asks again). `editors`: served only to a signed-in editor or admin, as for Blau.
FRIEDMAN_DICTIONARY_ENABLED=false # shared: M. A. Friedman's Judeo-Arabic dictionary, its own tab in the /browse dictionary panel, with the expression search (several words in order, a gap of 0-5 allowed between them; shared/friedman_service.py). Default OFF: the sidecar is a typographic candidate (a machine reading of the dictionary's published PDF files; it may contain errors). Necessary, not sufficient: the tab shows only where friedman_data/friedman.db is present AND passed the service's checks (schema, status, normalizer and recovery versions, the credit line, quick_check). 1/true/yes/on, read live. `editors`: served only to a signed-in editor or admin (a preview before release), as for Blau.
BLAU_VERB_FORM_KINDS= / FRIEDMAN_VERB_FORM_KINDS=   # shared: the kinds of card (Blau) or match (Friedman) "found by its verb form" a lookup shows, as letters, e.g. "A,B,D" (shared/ja_verb_forms.py: A the word's own key and a stem with a prefix of its own, III or V to X; B own key, stem I/II/IV, four letters or more; C the same with three; D a clitic-peeled key and a prefixed stem; E peeled, I/II/IV). Unset: A,B,D (the graded sample of 2026-11-11, recall first: 87-95% right where the word itself reaches nothing). Such cards appear only when the word itself reaches nothing in that dictionary; beside its own cards the same kinds give the "Other possible roots" chips. Set and EMPTY turns them off (nothing is built then). Read live.
BLAU_VERB_FORM_STEM_KINDS= / FRIEDMAN_VERB_FORM_STEM_KINDS=   # shared: of the kinds shown, those whose card opens on the stem the word fits (Blau: that stem's senses; Friedman: its paragraph) when exactly one listed stem fits it. Unset: Blau A,D; Friedman A,B,D (the kinds whose guessed stem was right 85% or more in the sample). Set and empty: every card opens on the whole entry, its stems as buttons. Read live.
GENIZAH_FRIEDMAN_DB_PATH=         # shared: read friedman.db from this file instead of %LOCALAPPDATA%\GenizahSearchPro\data\friedman_data\ or friedman_data/ beside the code (the lookup order of the other sidecars). Dev/CI only.
GENIZAH_BLAU_DB_PATH=             # shared: read blau.db from this file instead of %LOCALAPPDATA%\GenizahSearchPro\data\blau_data\ or blau_data/ beside the code: a rebuilt candidate (blau_data/blau-1.1.0.db) run beside the served file without replacing it. Dev/CI only.
EDITIONS_SEARCH_ENABLED=false  # shared: the scholarly editions (FGP, PGP) in the text search, beside the automatic transcriptions (shared/editions_search.py; the editions plan in the private repository). Off (the default), on, or `editors` (shown only to a signed-in editor or admin; the web caller decides who is one and passes the source choice, `sources`, to the research worker, which opens nothing while the switch is off). Necessary, not sufficient: the editions are searched only where <INDEX_DIR>/Editions is a coherent generation (one build id across the index, its browse map, format marker and meta; the schema's fields; the meta's document count: check_generation). With no `sources` passed, or `automatic`, the search is today's, row for row. Read live. The website's process opens the editions beside its engine at startup when the switch is not off (web/editions_assets.py); the public API, MCP and the ChatGPT facade search them only when the switch is `on` (they know no reader), by default (`sources` all).
NEW_READINGS_ENABLED=false / GENIZAH_READINGS_DIR=  # the website: a PREVIEW, off by default. The desktop: on wherever the downloaded readings.db is (desktop/readings_index.py builds its index); only 0/false/no/off turns it off. A second automatic transcription in dated batches, searched beside V0.8 and shown ahead of it (shared/new_readings.py). On the website the switch is necessary, not sufficient: ANDed with a whole generation (tantivy_db/, readings.db, readings.json) in GENIZAH_READINGS_DIR, by default <INDEX_DIR>/Readings. The public API is not changed by it.
IMAGE_SCALE_ENABLED=true  # shared: a scale bar and a measuring tool on the image: on the desktop in Browse, the Manuscript Viewer and the Joins Lab, and the bar alone in the fullscreen window, All pages and the Reading Desk (desktop/image_scale.py, desktop/image_measure.py); on the website on /browse and in the Joins Lab (shared/image_scale.py, web/components/image_scale.py); in both apps the lab's Compare shows two fragments at one scale (desktop/joins_pair.py); in the lab also each result's line spacing beside the fragment's, with a sort and a filter (shared/line_spacing.py; computed where FGP has none when WORD_POSITIONS_ENABLED and its file are there; this is in the desktop's Joins Lab too, shared/lab_measures.py), and in Compare the switch "Extend the lines" (web/components/line_guides.py, desktop/joins_line_guides.py), which also needs WORD_POSITIONS_ENABLED and its file; and, both apps, the Fragment Puzzle's fragments at their true size relative to each other, with the switch "Same scale", a scale bar and marks (shared/puzzle_true_size.py, web/components/puzzle_true_size.py, desktop/puzzle_true_size.py). On unless 0/false/no/off. The photographs of each library were checked against the rulers in them (2026-12-28); Manchester's are measured by those (shared/manchester_scale.py). A page whose photograph's size is not known has no bar, and the tool offers a scale set by hand. With WORD_POSITIONS_ENABLED on as well, a press on a line of writing measures the line (web/components/line_measure.py, desktop/image_measure.py), and the Puzzle, in both apps, has a switch "Extend the lines": each fragment's lines of writing drawn on past its edges (shared/puzzle_line_guides.py, web/components/puzzle_line_guides.py, desktop/puzzle_line_guides.py; on the desktop WORD_POSITIONS_ENABLED is on when unset); with either off, nothing of these is shown.
GAP_TOOL_ENABLED=true  # shared: what fits in a gap, on the image: on /browse (shared/gap_letters.py, web/components/gap_tool.py), and on the desktop in Browse, the Manuscript Viewer and the Joins Lab's own fragment (shared/gap_tool.py, desktop/gap_tool.py). On unless 0/false/no/off. It needs no size of the photograph and no IMAGE_SCALE_ENABLED: letters are counted by the page's own hand, from the places of its words, an automatic reading's or else an edition's (WORD_POSITIONS_ENABLED, word_positions.db). With those off or missing, and on a page without them, the reader first marks some clear writing to measure by.
WORD_POSITIONS_ENABLED=false  # shared: a word of the text on /browse, in the website's Quick View and on desktop Browse shows its place on the image, and a place its word (shared/word_positions_service.py). The website: off unless 1, true, yes or on. The desktop: unset is on, for whoever downloaded the file; 0 turns it off. Necessary, not sufficient: shown only where word_positions_data/word_positions.db is present AND passed the service's checks, for a page whose text on show matches the reading the positions were made with and whose image on show was compared with the photograph they were measured on. The website draws it with web/components/word_positions.py, the desktop with desktop/word_places.py; a switch beside the line numbers hides it for the reader.
READING_DIFFERENCES_ENABLED=true  # shared: Browse, both apps: "Where the readings differ" marks the words of the automatic reading on show that no other automatic reading of the page has, and a press on one shows it in each (shared/reading_differences.py; web/components/reading_differences.py with web/static/js/reading_differences.js; desktop/reading_differences.py). On unless 0/false/no/off, in both apps. Necessary, not sufficient: WORD_POSITIONS_ENABLED must be on and its file served, since Kraken's reading of a page is there; the page must have one, of the same writing as the text on show. The marks are on until the reader turns them off with the button over the text; the choice is kept.
TEXT_CORRECTIONS_ENABLED=true  # shared: leaves out of MiDRASH's own transcriptions the pieces named in text_corrections.db (another manuscript's text on a page), on screen, in every search and in exports, with [...] in their place and the published text among the page's versions (shared/text_corrections.py). Necessary, not sufficient: without the file, or for a page whose text is not the one a correction was made for, the text stays as published. Read once: a restart after a change.
GENIZAH_TEXT_CORRECTIONS_DB_PATH=   # shared: read text_corrections.db from this file instead of %LOCALAPPDATA%\GenizahSearchPro\data\text_corrections_data\ or text_corrections_data/ beside the code. Dev/CI only.
NEW_PAGES_ENABLED=true  # shared: pages MiDRASH-v0.8 has no text of, read since (new_pages.db, shared/new_pages.py): on Browse, in the page counts and in the search. Necessary, not sufficient: the file is part of the readings' generation (NEW_READINGS_ENABLED on the website), and counts only with the search index that was made with it and when it says what its readings were made from.
GENIZAH_WORD_POSITIONS_DB_PATH=   # shared: read word_positions.db from this file instead of %LOCALAPPDATA%\GenizahSearchPro\data\word_positions_data\ or word_positions_data/ beside the code. Dev/CI only.
SHELFMARK_TREE_ENABLED=true  # shared: the shelf tree (shared/shelfmark_tree_service.py; the shelf tree picker plan, private repository). On unless set off; necessary, not sufficient: both apps offer "Pick from the shelf", the manuscript's place on the shelf and previous / next in shelf order only where shelfmark_tree_data/shelfmark_tree.db is present AND passed the service's checks (schema version, required tables, leaf count; web/shelfmark_tree_assets.py, desktop/widgets/shelfmark_tree_picker.py::shelf_tree_service). Without the file, Browse's previous / next keep the transcription file's order. On the desktop, a missing file no longer hides "Pick from the shelf": the button shows and offers to install the tree from the Data Manager (desktop/data_manager.py::shelf_button_shown); switched off, it stays absent. Each app opens the file once at startup (the desktop off the UI thread; the file comes through the Data Manager): a new file or turning the switch on needs a restart.
CATALOG_TEXT_SEARCH_ENABLED=true  # shared: the catalogue text search (shared/catalog_text_service.py). Default ON in both apps since 2026-12-21 (it was OFF on the website until the file was on the server): only 0, false, no or off turn it off; unset, empty or anything else leaves it on, so a lost or mistyped line cannot hide the catalogue. Necessary, not sufficient: the search is offered only where the file is present AND passed the service's checks (schema and normalizer versions, required tables, row count). With both, the website offers the Catalog mode (`%`), its Near spellings and Automatic translations switches, the catalogue offer under an empty text search and Latin-script queries searched in the catalogue, and the public API and MCP answer `search_mode='catalog'` (refused with `catalog_unavailable` otherwise; web/catalog_assets.py). Without the file nothing is offered, so the code can still go up before the file (decision 0004). The web app opens the file once at startup, unless the flag is turned off, and logs drift from the installed FJMS and PGP sidecars. The desktop app shows its Catalog mode wherever the file is installed (the Data Manager downloads it), hidden when the flag is turned off (desktop/catalog_search.py). Read live, but the file is opened at startup: turning the flag back on after starting with it off needs a restart.
COMPOSITION_PHRASE_CANDIDATES_ENABLED=false  # shared: Parallels Search, chunk method (Exact, Variants, Fuzzy; not the letter-level method), shared/composition_phrase.py. Default OFF on both apps: each chunk reads the first 50 documents holding its words anywhere, in BM25 order, and `max_freq` counts the documents among them that hold the words (so 50 or more never filters). ON: a chunk's candidates are the pages holding every word in every spelling its verifier accepts, the pages holding the words as a near phrase ranked first; it reads them within a budget (Config.COMPOSITION_CHUNK_READ_BUDGET, at least two documents for each of max_freq + 1 pages, at most COMPOSITION_CHUNK_READ_CAP), then the whole-manuscript and part documents for matches across a page break (COMPOSITION_CROSSING_READ_BUDGET); `max_freq` counts distinct pages holding the verified phrase; a chunk left undecided keeps its pages and marks the run partial ("N+"); a row is filtered as common only when every chunk that matched it is. The "?" of Max frequency (shared/option_help.py PHRASE_ENTRIES), the API's description of `max_freq` and the /api/parallels echo (`max_freq_counts`, present only when ON) follow it. Needs only the main index. Read on every search (shared/composition_phrase_switch.py), so a research worker sees what the web process sees; the API's description is chosen at startup. Measure query time, candidates per chunk and how often runs end partial on the real index before turning it on.
PASSAGE_MULTI_WITNESS_ENABLED=false / SEARCH_API_PASSAGE_MAX_WITNESSES=25   # web-only. Multi-witness passage search; ANDed with passage_available(). NEVER concatenate witnesses here -- the posting budget starves (48% vs 74% fused, and worse than ONE witness). Rejected for method='chunk', where union and concatenation measured identical. Contract: docs/SEARCH_API.md.
MIDRASH_MSS_LINKS_ENABLED=true   # web-only. Default ON. The links to MiDRASH's Hebrew Manuscripts Search (mssearch.midrash.eu: full manuscripts from Paris, the Vatican and Oxford, not in this site's index): a line under the home page's tool cards, the search page's line before a search and after one, and Parallels Search's link (web/components/midrash_link.py; addresses in shared/midrash_mss.py). Links only, nothing reads the site. A reader hides them for themselves with the X on each (Settings shows them again); this switch is for everyone. Set 0 to remove every one at once: when the site moves, or when this site indexes the same manuscripts. Read on each page build; no data behind it.
MCP_ENABLED=false   # web-only. Default OFF. Gates the public MCP server at POST /mcp (web/mcp_server.py), which replaces the GenizahSearch GPT before OpenAI retires custom GPTs on 2026-12-11. Necessary but NOT sufficient: register_mcp_server() also requires the /api/chatgpt facade to be registered, and adds NO route otherwise, so /mcp is a plain 404. Read once at import; changing it needs a restart. /terms, /support and /ai/privacy (web/public_pages.py) do not depend on it.
MANUSCRIPT_INDEXING_ENABLED=false   # web-only. Default OFF. Three states: false (unset, or anything not understood), true (1/yes/on), withdraw. Lets search engines index the plain record (/manuscript/<sys_id>) and the whole text (/manuscript/<sys_id>/text). Necessary but NOT sufficient: web/manuscript_indexing.py indexes a page only when every source it shows has an entry in SOURCES, is not marked exclude, and is credited on the page in a reasonable way, visibly, where it belongs (before each text, in its own block; on the record, in the section showing the source; never inside hidden markup or a transcription): its name, a link to it, and its licence where the repository records one (today only the MiDRASH transcriptions': CC BY 4.0). Every part must have been read, and (the whole text) a text shown and none held back. Every source the plain pages show has an entry and none is excluded, so true opens robots.txt to the records and the whole texts (Disallow: /manuscript/*/page/ only; without an entry for NLI's catalogue data, the whole texts alone, Allow: /manuscript/*/text inside Disallow: /manuscript). An indexable page says noarchive (no noindex) and is canonical to itself; one page's own page (/page/<uid>) is never indexed. With true, a search engine (by User-Agent) asking for a page that would be indexed but for a part not read or texts held back for its limits gets 503 (record) or 429 (whole text) with Retry-After instead of the cut page; anyone else gets the cut page as before. To keep one source's pages out, set exclude=True on its Credit in SOURCES (pages noindex, robots.txt unchanged); never delete a live entry. THE WAY BACK FROM true IS withdraw, NEVER false: withdraw keeps robots.txt open as widely as true ever could (every plain page but /page/<uid>), serves noindex on every plain page and lists no plain page in the sitemap, so crawlers can read the noindex; false at once would forbid them the pages and leave what they indexed in their index. Stay in withdraw until the search engines' own reports show the plain pages gone from their index, then set false. Read once at import; changing it needs a restart.
MANUSCRIPT_SITEMAP_CHUNKS=0   # web-only. How many 40,000-address files of the plain pages' sitemap (sitemap-manuscript-texts-<n>.xml, and -records- while NLI's catalogue data has an entry) sitemap.xml lists: the rollout's step, raised while watching the load. Only the kinds robots.txt opens (above), never while withdrawing; 0 (the default) lists none even then. While the records are listed and NLI's catalogue data is not excluded, each records file (40,000 manuscripts) also takes the Browse files of the same manuscripts (sitemap-manuscripts-<n>.xml, 20,000 each: two, or the one left for the last records file) out of sitemap.xml, so search engines are pointed at the plain record instead of Browse (web/manuscript_indexing.py::records_cover); with the corpus's 255,723 manuscripts, 7 lists every record and no Browse file. Otherwise (NLI's catalogue data excluded, or the records and Browse lists differ) every Browse file stays listed beside the records. Browse stays indexable and its files are still served. Read per request from the process's environment: a change in .env needs a restart, and crawlers may keep sitemap.xml a day.
OPENAI_APPS_CHALLENGE=   # web-only. The domain-verification value from OpenAI's plugin submission form, served as text/plain at /.well-known/openai-apps-challenge (web/public_pages.py). Unset/empty (the default) answers 404. Read per request. Set it only while submitting or re-verifying.
AI_CHATGPT_PLUGIN_URL=   # web-only. The public ChatGPT plugin listing URL, set once OpenAI has approved AND it is published. Switches /ai to an "Add to ChatGPT" button and the home page's AI tools card to an "Add to ChatGPT" link, sends /chatgpt to it, and removes the GPT. Only https:// values count (anything else publishes nothing). Unset (the default): the site offers the GPT until 2026-12-11. Read per request; .env changes need a restart.
AI_CLAUDE_CONNECTOR_URL=   # web-only. The public Claude directory listing URL for the connector, once listed. Adds an "Add to Claude" button to /ai and an "Add to Claude" link to the home page's AI tools card. https:// only. Unset: no Claude button.
AI_LAUNCH_ANNOUNCE_UNTIL=   # web-only. A date (YYYY-MM-DD): through that day, while a listing is live, the home page's AI tools card says "New: GenizahSearch in ..." (typically four weeks from launch). What's New (the two listings' stops, shown while a listing is live) does not depend on it.
PASSAGE_PARALLELS_ENABLED=false   # web-only. Gates method='passage' on /api/parallels + the parallels-page method selector. Necessary but NOT sufficient: web/passage_assets.py::passage_available() ANDs it with the passage index's startup-loaded readiness (shared/passage_index.py::open_index is itself fail-closed: manifest, layout/normalizer version, bit budgets, byte order, CSR sanity, declared-vs-actual file sizes). Flag-ON + index-missing/corrupt hides cleanly.
GENIZAH_PASSAGE_DATA_DIR=/path/to/dir   # dev/CI-only. Overrides the dir web/passage_assets.py opens the passage index from (default: repo-root passage_index/current/, gitignored, multi-GB, machine-local). Read ONCE at import.
GENIZAH_PRIVATE_DIR=/path/to/GenizahSearch-private   # dev-only (scripts and tests). The private repository's checkout. Unset = the folder GenizahSearch-private beside the MAIN checkout (also from a worktree); scripts/private_repo.py and tests/private_records.py decide it in one place. Tests that need a private record skip without it; scripts that need one stop with a clear message. Leave unset in CI.
GENIZAH_RECALL_HARNESS_CANDIDATES=   # dev-only (scripts/measure_search_recall.py). 1: the search recall harness may run its two candidate variations of Fuzzy (fuzzy_maxshort, fuzzy_weighted; shared/fuzzy_profiles.py, docs/guides/SEARCH_RECALL_HARNESS.md "Candidate modes") when they are named in --modes. Off unless exactly 1; read at each use. Not a setting of the website, the desktop, the API or MCP, which cannot name either candidate; setting it there changes nothing.
DICTA_API_URL=https://...   # optional. Overrides the Dicta completions endpoint that shared/dicta_client.py uses (batch translation scripts, the website's Translate buttons, the desktop's field translation). Unset = the built-in endpoint.
DICTA_PRIORITY_HEADER=... / DICTA_PRIORITY_KEY=...   # single-operator machine only, optional. Priority access to the Dicta API for the batch translation scripts (higher rate limits, more workers); both must be set. Never commit their values.
GENIZAH_DEV_THIN_BUILD=           # the desktop build only (GenizahSearchPro.spec). 1: build even when scripts/check_thin_bundle.py --source refuses (no keys pinned, a floor of 0), to test the screens of an install without research data. The build then carries NOT_FOR_RELEASE.txt, which check_thin_bundle.py --dist (build_app.bat, CompileScriptGenizah.iss) refuses, so it never becomes an installer (decision 0013). Leave unset.
GENIZAH_DATA_RELEASE_URL=         # desktop, hand tests only. The GitHub releases-API URL whose signed update list (data-manifest-<seq>.signed.json) the research-data update and the Data Manager read, instead of data-latest (desktop/data_update.py::release_url). Accepted only for this project's own repository (https://api.github.com/repos/gershuni/GenizahSearch/releases/...), so a test can point at a prerelease such as releases/tags/data-test holding a list signed with a pinned key (the desktop smoke checklist, kept in the private repository). The list is verified there as on data-latest. Leave unset.
GENIZAH_FJMS_DB_PATH=/abs/path/fjms_enrichment.db   # dev-only (both apps). An explicit fjms_enrichment.db for shared/fjms_service.py, ahead of its auto-detection (%LOCALAPPDATA%\GenizahSearchPro\data\fist_data\ first, then repo-root fist_data/). Its use: a git worktree under .claude/worktrees/ carries none of the gitignored sidecars, and the FJMS file (~1.5 GB) is the one not worth copying, so a worktree session points this at the main checkout's fist_data\fjms_enrichment.db. NEVER bridge a worktree with a junction or symlink instead: `git worktree remove --force` and `rm -rf` walk a junction into the main checkout and empty its data folders (CLAUDE.md "How to work here", scripts/check_worktree_links.ps1). The other sidecars (nli_data, fgp_data, pgp_data, blau_data) have no such variable: copy them under %LOCALAPPDATA%\GenizahSearchPro\data\<dir>\, which every shared/*_service.py checks first. Leave unset in production.
GENIZAH_RESEARCH_WORKERS=1 / GENIZAH_RESEARCH_PRESTART=1   # web-only. Search workers (web/research_jobs.py): how many searches run at once across ALL visitors (default 1, max 4; the rest wait in one queue, a visitor's search before any API job, and the API's jobs run on at most one worker fewer than this), and whether each slot starts its next worker ahead of the search so it skips the ~6 s catalogue load (default ON; an idle warm worker holds ~400 MB). A Title/Shelfmark lookup of up to 100 manuscripts (web/research_jobs.py INLINE_METADATA_ROWS) runs in the server process, in no worker and in no queue. The other GENIZAH_RESEARCH_* knobs and the trade-offs: docs/search-matching-timeouts.md.
GENIZAH_EDITIONS_WORKERS=1   # web-only. The editions leg's own worker slots (web/research_jobs.py::get_editions_queue, default 1, max 4), beside GENIZAH_RESEARCH_WORKERS: a search with editions (`sources` all) runs its two legs at once, the main index in the main queue and the editions index here, so the editions never wait behind another visitor's search nor take a slot from one. Started with the website where the editions are open; each slot keeps a warm worker as the main queue does (~400 MB idle). Its slots are numbered after the main queue's, so their workers run on other CPUs.
GENIZAH_INDEX_DIR=/path/to/folder   # both apps and every script that imports shared/config.py. Names the index folder (Config.INDEX_DIR: the search index, caches, settings, lists, My Library, genizah.log) outright, ahead of the portable <repo>/Genizah_Index, the legacy ~/Genizah_Tantivy_Index and %LOCALAPPDATA%\GenizahSearchPro\Index. Read once, when shared/config.py is first imported; the folder is made if missing, and if it cannot be made the import fails (never the portable folder instead). build_index.py --index-dir sets it for its own process before importing anything, so the build's logs go into that folder and nothing is made or written in <repo>/Genizah_Index or in the live index folder; set by hand, build_index.py also makes no Genizah_Index next to the code. Why: build_index.py used to make <repo>/Genizah_Index whatever its arguments, and its loggers wrote there before --index-dir was read; on a machine whose index is in ~/Genizah_Tantivy_Index, that empty folder then became the index folder of the app and of every script run from the repository. Set, it also turns off the desktop's chosen data folder (location.txt, decision 0014), as a portable Genizah_Index does: the databases are read from %LOCALAPPDATA%\GenizahSearchPro\data whatever folder the user moved the data to, Settings names the folder and says it was set by GENIZAH_INDEX_DIR, and Move is not offered. Leave unset otherwise.
GENIZAH_EDITIONS_DIR=/path/to/Editions   # dev and gates only. The editions generation directory (shared/editions_indexer.py::default_generation_dir) instead of <INDEX_DIR>/Editions; read at each call, so research workers started with it read the same generation (scripts/verify_editions_search.py --web-timing sets it). Leave unset in production.
PUZZLE_UPLOAD_SECRET=xxx (optional - HMAC secret for puzzle upload tokens; auto-generated if unset)
POSTHOG_IP_SALT=xxx (optional - HMAC salt for hashing client IPs; auto-generated if unset, production should set explicitly so hashes survive restarts)
# FORWARDED_ALLOW_IPS -- do NOT set it, not even to an empty value (uvicorn's own var). Unset = trust only 127.0.0.1 (nginx): uvicorn rewrites request.client to the right-most X-Forwarded-For entry not from a trusted host -- the one nginx appends as $remote_addr -- and every per-IP limiter and the PostHog IP hash key on that. EMPTY (a bare "FORWARDED_ALLOW_IPS=" line in .env, which web/main.py loads) trusts no host at all: request.client stays 127.0.0.1 and the puzzle limiter keys every visitor together. NEVER '*': uvicorn then takes the LEFT-most entry, which the visitor writes. Both pinned by tests/test_api_hardening_behind_cloudflare.py. Behind Cloudflare that appended entry is the visitor only with nginx's realip snippet (scripts/genizah_cloudflare_realip.conf).
API_TRUSTED_PROXIES=   # must stay EMPTY in this deployment (web/api_hardening.py). Extra LITERAL addresses (comma-separated, no CIDR) skipped when walking X-Forwarded-For; loopback is always trusted. NOT harmless: uvicorn has already resolved request.client to the visitor, so a visitor whose address is listed is skipped again and keyed on the entry to its left, which it wrote itself (XFF "F, V, V" with V listed -> F, for the API limiters and the PostHog hash; pinned by tests/test_api_hardening_behind_cloudflare.py). Never put Cloudflare ranges here -- nginx's realip snippet is where Cloudflare is trusted.

# Search API (public HTTP/JSON API over the corpus)
SEARCH_API_MODE=open                  # open | localhost-only | disabled (flippable per request, no restart)
SEARCH_API_RATE_LIMIT=120             # per-IP requests/minute; shared ceiling but each endpoint has its own bucket (raised 30->120 in 2026-06 for API research)
SEARCH_API_POSTHOG_SAMPLE_N=1         # capture every Nth API request to PostHog
SEARCH_API_BROWSE_TIMEOUT=1.0         # per-source enrichment timeout (PGP/FJMS/NLI), seconds
SEARCH_API_BROWSE_CORE_TIMEOUT=2.0    # core BrowsePage fetch timeout, seconds
SEARCH_API_BROWSE_CORE_WARMUP_TIMEOUT=45.0  # core budget while the browse map is still loading (GenizahService.is_warm() False); the first resolution after start pays an 18 s cold pickle+repair load, so requests in that window WAIT instead of 504ing; normal budget resumes once warm
SEARCH_API_CORE_TIMEOUT=30.0          # interactive baseline (exact/title/shelfmark/responsa); runs in executor off the event loop -> 504 core_timeout
SEARCH_API_VARIANTS_TIMEOUT=60        # /api/search variants-mode core timeout (s); heavy tier
SEARCH_API_FUZZY_TIMEOUT=110          # /api/search fuzzy-mode core timeout (s); heaviest mode. 110, NOT 300: bounded by the edge proxy, not by the engine -- see the note below
SEARCH_API_PARALLELS_TIMEOUT=110      # /api/parallels composition core timeout (s). Same 110 s edge bound as fuzzy
SEARCH_API_HEAVY_CONCURRENCY=2        # max concurrent heavy (variants/fuzzy/parallels method=chunk) requests; over -> 503 heavy_search_busy + Retry-After
SEARCH_API_INTERACTIVE_CONCURRENCY=2  # max concurrent synchronous NON-heavy /api/search requests (exact/title/shelfmark/responsa); over -> 503 search_busy + Retry-After. Without it one client's searches can stack up in the research queue every visitor shares (GENIZAH_RESEARCH_WORKERS). Background jobs bypass it (their own admission: two per client, 32 in all).
MANUSCRIPT_DETAILS_DAILY_LIMIT=2000   # per-address requests to /api/chatgpt/manuscript-details in a trailing 24 h, its OWN budget (not SEARCH_API_DAILY_LIMIT); MCP get_manuscript_details calls count, since they reach the route as the visitor. Over -> 429 daily_limit_reached pointing to /terms and /support. 0 disables.
GOOGLEBOT_DAILY_EXEMPT_ENABLED=false  # web-only. On (1/true/yes/on): verified Googlebot spends no daily budget on the plain record page (/manuscript/<id>, MANUSCRIPT_DETAILS_DAILY_LIMIT) and the whole-text page (/manuscript/<id>/text, SEARCH_API_DAILY_LIMIT, one request a text), and on the whole-text page none of the per-minute browse limiter either (SEARCH_API_RATE_LIMIT: once Cloudflare stopped refusing Google on 2026-12-17, that limiter alone refused it 381-620 whole texts a day, which Google reads as server errors); the record page keeps its per-minute limiter, and the details API, MCP, the shelfmark lookup and each transcribed page's own page are unchanged. Verified = a Googlebot user agent AND an address in the ranges Google publishes (developers.google.com/static/search/apis/ipranges/googlebot.json), which a thread started at startup fetches once a day (an hour after a failure) and never a request; a list older than 14 days, or one naming a network broader than /16 (IPv4) or /32 (IPv6), is not used, and then nobody is exempt (web/verified_googlebot.py). Why: Google crawls from few addresses (three of them up to 15,900 Browse pages a day each, 2026-12-13), so a crawl moved to the plain pages by MANUSCRIPT_SITEMAP_CHUNKS would be refused at 2,000 a day. Read per request; the refresh thread starts only when the switch is on at startup, so turning it on needs a restart.
SEARCH_API_DAILY_LIMIT=2000           # per-address requests in a trailing 24 h, ONE budget across /api/search, /api/browse and /api/parallels (capabilities/criteria not counted); over -> 429 daily_limit_reached + Retry-After (time until enough of the oldest requests leave the window for the bucket to fall under the CURRENT limit: the oldest one normally, a later one right after you lowered the limit below a bucket's size). 0 disables. The per-minute buckets stop bursts, not a slow steady pull. The over-budget attempt itself is not recorded, so a bucket never exceeds the limit in memory; a request that is admitted and then refused as invalid (400) or busy (503) IS counted, because the check runs before validation and the concurrency budgets. Claude/ChatGPT connectors share egress addresses, so watch `daily_limit_reached` in PostHog (`search_api_request.error_code`) before lowering it.
SEARCH_API_PASSAGE_TIMEOUT=30         # /api/parallels method='passage' core timeout (s); own ceiling, unrelated to SEARCH_API_PARALLELS_TIMEOUT
SEARCH_API_PASSAGE_CONCURRENCY=4      # max concurrent method='passage' requests; its OWN semaphore + ThreadPoolExecutor(max_workers=4), never the default executor -> 503 passage_search_busy + Retry-After
SEARCH_API_FUZZY_MAX_LIMIT=500        # fuzzy result-cap ceiling (recall over precision; non-fuzzy stays 100)
SEARCH_API_MAX_DEPTH=1000             # deepest position a /api/search `cursor` reaches (web/search_paging.py), bounded 1..10000, never below a mode's own largest limit (fuzzy: SEARCH_API_FUZZY_MAX_LIMIT); catalog at most its 5,000 kept rows. Each page is one request on the per-minute limit and the daily budget, so this bounds how deep one search can be read, not how much an address can take.
SEARCH_API_CACHE_TTL=300              # seconds the web process keeps a complete /api/search result (web/search_result_cache.py) for repeated requests and later pages; 0 turns the cache off. Per process; keyed by the request and the generation token (the index, editions and sidecar files' mtime/size plus a per-process epoch, so a restart empties it and expires every cursor). Never stores an error, a time cut-off, a partial/limited crossing result, a result whose editions leg failed, or one built while FJMS was unavailable.
SEARCH_API_CACHE_MAX_BYTES=67108864   # bytes of serialized items the cache holds (64 MB, counted as the stored JSON bytes plus per-item overhead); least recently used out first; an entry over an eighth of this is not stored.
SEARCH_API_CACHE_MAX_ENTRIES=512      # searches the cache holds.
SEARCH_API_BROWSE_TEXT_CAP=4000       # default char cap for transcription text; ?text_cap=N override bounded [100, 10000]

# WHY 110 AND NOT 300 on the two heavy timeouts above.
# These are SYNCHRONOUS endpoints behind an edge proxy that abandons the
# origin connection somewhere between a measured 97.0 s success and a
# measured 125.2 s 524. A 300 s ceiling is therefore undeliverable: the
# client never receives our documented JSON `core_timeout` 504, it receives
# the proxy's opaque non-JSON error page. 110 sits above the success and
# below the giveup, so OUR timeout wins the race.
#
# Setting these back to 300 does not buy longer searches -- it only replaces
# an honest 504 envelope with an opaque proxy error, AND the bundled skill
# client now stops at 130 s (110 + margin), so the caller would hit its own
# socket timeout first. Raise them only for a deployment that is NOT behind
# such a proxy, and raise the client timeout with them.
#
# This block is the canonical reference, so it is checked against the code:
# tests/test_env_vars_doc_matches_code.py fails if a default quoted here
# disagrees with web/search_api.py. Keep this file and the code in sync --
# env wins over the code default, so a stale default here would lead an
# operator following this guide to restore a bug the running code avoids.

# Skill-side (cairo-genizah-research skill consumer)
GENIZAH_API_BASE=https://genizahsearch.com    # overrides --base-url CLI flag (env wins)
GENIZAH_SKILL_REQ_PER_MIN=96                  # skill self-throttle, leaves 24 rpm headroom under server's 120 rpm

# Web memory remediation (2026-07-08 allocator-ratchet attribution; web-only)
GENIZAH_MALLOC_TRIM_SECONDS=300       # periodic glibc malloc_trim(0) loop interval (0 disables; Linux-only, web/malloc_trim.py)
GENIZAH_MALLOC_TRIM_MIN_GROWTH_MB=64  # adaptive: trim only when RssAnon grew this much since the last trim (0 = every tick)
GENIZAH_STORAGE_RETENTION_DAYS=90     # delete .nicegui storage-user files untouched for N days at startup (0 disables;
                                       # a browser absent longer is logged out on return — auth_session lives in the file)
NLI_CACHE_MAX_ENTRIES=20000           # metadata nli_cache LRU bound (code default 75000)
IIIF_MANIFEST_CACHE_MAX_ENTRIES=1500  # IIIF manifest cache bound (code default 5000)
GENIZAH_GC_FREEZE=1                   # gc.collect(); gc.freeze() ONCE after the startup loaders finish (web/gc_freeze.py), so
                                       # full collections stop walking the 0.6-0.84 M startup objects on the event loop;
                                       # 0/false/no/off disables. Frozen objects leave gc.get_objects(): /_internal/objgraph
                                       # reports gc_freeze_count and takes action=unfreeze / action=refreeze. It pins
                                       # everything alive then, incl. early visitors' page state (cyclic garbage among
                                       # it stays until action=unfreeze): ~3 MB per ~1,200-element page open at that
                                       # moment (measured 2026-10-21), once -- and again at every action=refreeze.
GENIZAH_GC_FREEZE_MAX_WAIT_SECONDS=180 # freeze anyway after waiting this long for the MetadataManager threads, the FL-ID
                                       # build and the FJMS prewarm (the log line then names what is still running)
GENIZAH_GC_FREEZE_POLL_SECONDS=1.0    # how often the wait re-checks those loaders

# Perf watch (web-only, web/perf_watch.py). Default ON and deliberately quiet — nothing is
# logged while the app behaves. It is the server-side trace of a slow response: the proxy's
# access log has no request time.
GENIZAH_PERF_WATCH=1                  # 0/false disables BOTH signals below
GENIZAH_SLOW_REQUEST_MS=1500          # log any http request slower than this (all paths, incl. static)
GENIZAH_LOOP_LAG_MS=300               # log event-loop stalls above this — THE decisive signal: uvicorn
                                       # runs ONE worker, so sync Supabase/NLI I/O on the loop stalls every
                                       # concurrent request incl. static files, while burning no CPU (so it
                                       # is invisible in load average)
GENIZAH_LOOP_LAG_INTERVAL=1.0         # lag monitor tick, seconds (floor 0.1)
GENIZAH_NOT_SCHEDULED_MS=60000        # (2026-08-19) above this, a tick that burned almost no CPU is
                                       # reported as "monitor NOT SCHEDULED" and kept OUT of max_lag_ms:
                                       # the process stopped running (laptop asleep, container throttled,
                                       # Windows console paused by a QuickEdit selection), it was not
                                       # blocked, and must not set the all-time maximum that every
                                       # other perf line quotes. Each real stall now also names its KIND
                                       # from the same CPU measurement — GIL-bound Python (a run.io_bound
                                       # worker counts) vs blocking I/O on the loop.
GENIZAH_PERF_SUMMARY_SECONDS=300      # periodic counter summary; 0 disables

# User-perceived latency (2026-10-20; web-only, web/ux_timing.py + web/static/js/ux_timing.js).
# One PostHog event, `ux_timing`, per measured action: a Browse page turn or first page, a
# search's first visible rows, a Quick View, an add-to-list or a comment -- from the user's
# click (or the navigation, for a URL-started load) to the next paint, split into
# server_ms / transport_ms / render_ms, with the page image's load time (img_ms) apart.
# Event v2 (2026-11-22) adds the image the reader ends up seeing, followed across the page's
# second draw: img_final (full / fallback / error / moved_on / timeout), img_full_ms and
# img_source (nli, cambridge, manchester, jts, katz, oxford, nli_direct).
# $web_vitals cannot see these: in-page NiceGUI updates are websocket round trips. Nothing is
# sent without POSTHOG_API_KEY, and posthog-js keeps its localhost opt-out.
UX_TIMING_ENABLED=1                   # 0/false turns the browser side off (the head snippet is not served)
UX_TIMING_SAMPLE_RATE=1.0             # share of page loads that send events (~5k real events/month at 1.0)

# NLI resilience env knobs (added 2026-05-25)
NLI_CIRCUIT_THRESHOLD=3               # Consecutive failures to trip the shared circuit breaker
NLI_CIRCUIT_WINDOW=60                 # Seconds the breaker stays open before auto-recovery probes
NLI_CONNECT_TIMEOUT=3                 # Connection timeout (seconds) for all NLI/IIIF/Rosetta fetches
NLI_IIIF_READ_TIMEOUT=5               # Read timeout (seconds) for IIIF manifest JSON fetches
NLI_MARC_READ_TIMEOUT=3               # Read timeout (seconds) for MARC bib XML fetches
NLI_IMAGE_READ_TIMEOUT=5              # Read timeout (seconds) for NLI image-bytes fetches

# Existing NLI knob — default changed from 20 -> 1:
NLI_SEMAPHORE_TIMEOUT=1               # Max seconds to wait for a slot in the 8-slot NLI semaphore
                                       # (previously 20; waiting >1s burns threadpool workers)

# (Other existing NLI knobs unchanged: NLI_CACHE_TTL, NLI_FAIL_CACHE_TTL, NLI_MAX_CONCURRENT_FETCHES)

# Library hosts other than NLI (2026-12-06, GS-111). A circuit breaker per host
# (shared/host_circuit_breaker.py; every NLI host stays on the one NLI breaker above), split
# timeouts (shared/upstream_fetch.py), and on the web an admission queue per library
# (web/upstream_admission.py) whose admitted fetches run in that library's own threads, never
# in the shared pool of 40. A refusal or an open host is 503 with Retry-After, never kept.
HOST_CIRCUIT_THRESHOLD=5              # consecutive failures (timeout, connection error, 5xx, 429) that
                                       # open a host's breaker; above NLI's 3 because a key is one host
HOST_CIRCUIT_WINDOW=60                # seconds an open host breaker refuses before trying again
UPSTREAM_CONNECT_TIMEOUT=3            # connect timeout, seconds, for library images and manifests
UPSTREAM_IMAGE_READ_TIMEOUT=15        # read timeout (longest gap between bytes) for a library's IIIF
                                       # image up to 2000 px; the desktop has used 10 with the same hosts
UPSTREAM_MANIFEST_READ_TIMEOUT=5      # read timeout for a library's IIIF manifest (CUDL, Figgy, LUNA)
UPSTREAM_HOST_MAX_FETCHES=6           # web: fetches one library may run at once (its own threads)
UPSTREAM_HOST_QUEUE_WAIT=10           # web: seconds a request may wait for a slot before a 503
UPSTREAM_HOST_MAX_QUEUED=64           # web: requests that may wait per library; past it, 503 at once

# NLI image proxy's disk stores (2026-10-21; web-only, web/nli_image_store.py). Both are caches:
# deleting them is safe, they refill from NLI. Locations are read on every call; unset means
# under INDEX_DIR, an EMPTY value turns that store off. tests/conftest.py points both at a
# temporary folder per test.
NLI_DISK_CACHE_TTL=2592000            # how long a manuscript's NLI image ids are kept, seconds (30 days;
                                       # 0 turns the store off). Until 2026-10-21 the JSON file this
                                       # governed held only the last 5 minutes (see the changelog)
NLI_FL_ID_STORE_FILE=                 # the image-id store, SQLite (default <INDEX_DIR>/nli_fl_ids.db).
                                       # Manifest lists only: a MARC-fallback list (usually one image)
                                       # stays in memory for NLI_CACHE_TTL. The old nli_fl_ids_cache.json
                                       # is not read (it mixes the two) and is safe to delete
NLI_THUMB_CACHE_DIR=                  # kept thumbnails (default <INDEX_DIR>/nli_thumbs): the IIIF JPEG of
                                       # a page, written the first time the proxy fetches it, read before
                                       # the NLI breaker -- so it shows during an outage. Layout:
                                       # w<width>/<md5(sys_id)[:2]>/<sys_id>_s<suffix>_p<page>.jpg
NLI_THUMB_CACHE_WIDTHS=300            # widths kept on disk, px, comma-separated (the grids fetch 300; 600 and
                                       # 2000 stay in memory only, so many widths cannot mean many copies)
NLI_THUMB_CACHE_MAX_MB=10240          # the folder's size cap (about 26 KB a thumbnail); 0 = no cap. Measured
                                       # at startup in the background; nothing is written until it is
NLI_THUMB_CACHE_MIN_FREE_MB=2048      # no thumbnail is written while the disk has less free space than this

# The parsed NLI answers kept on disk (2026-11-03; both apps, shared/nli_metadata_store.py): the MARC
# record and IIIF manifest of every manuscript MetadataManager fetched, one SQLite file beside the
# FL-id store. A fresh row answers without asking NLI; an older one is refreshed and, when NLI cannot
# answer (breaker open, 5xx, timeout, an error page), served marked stale with its date, so /browse
# keeps its catalogue record and image list through an outage (PostHog: 4,338 breaker opens in the
# 30 days to 2026-11-03). Only a parse with content is written. A cache: safe to delete, refills.
# A record from before its table of contents was read still answers; only an open Info pane asks again.
# The records of a codex's works are here too, for 180 days (shared/codex_contents.py).
NLI_METADATA_STORE_FILE=              # the file (default <INDEX_DIR>/nli_metadata.db); an EMPTY value turns the
                                       # store off. tests/conftest.py points it at a temporary file per test
NLI_METADATA_STORE_TTL=2592000        # seconds a row answers in NLI's place (30 days, as NLI_DISK_CACHE_TTL);
                                       # the manifest memory cache ages with it too. 0 = ask NLI on every call
                                       # and keep the row for outages only; rows are never dropped for age,
                                       # since an old row is what an outage is served from
NLI_METADATA_STORE_MAX_ROWS=200000    # row cap (about 2 KB a row, so 400 MB at most); past it the oldest-fetched
                                       # rows go, at each write and at web startup. 0 = no cap

# Library image routes (/api/nli_image, nli_image_by_sysid, cambridge/manchester/jts/oxford_image, bodleian_image;
# web-only, web/api.py). Since 2026-10-19 they set no session cookie, so these lifetimes reach
# Cloudflare as well as browsers -- Cloudflare keeps them only under a Cache Rule for those paths
# (no file extension). Only 200 image bytes get the lifetime; a 404/error/redirect is no-store.
IMAGE_HTTP_MAX_AGE=604800             # Cache-Control max-age of image bytes, seconds: a week (set 2026-10-19; was a fixed 600; 0 = no-store)
IMAGE_CACHE_MAX_ENTRIES=2048          # in-memory image cache entries over 5 shards (was 512, ~100 per library --
                                       # less than one Visual Similarity grid); memory is bounded by the next line
IMAGE_CACHE_MAX_BYTES=268435456       # in-memory image cache byte cap (256 MB, unchanged)
IMAGE_CACHE_TTL=600                   # in-memory image cache lifetime, seconds (unchanged)

# The image proxies' counters per address (2026-11-30; web-only, web/image_proxy_limits.py). Every
# GET/HEAD to /api/nli_image, nli_image_by_sysid, cambridge/manchester/jts/katz_image, oxford_image,
# oxford_image_url, oxford_images, bodleian_image, proxy_image, puzzle_image, puzzle_ext_image, puzzle_folios,
# puzzle_photo_size and puzzle_lines is charged to the visitor's address (_resolve_rate_limit_key), the minute limit first, so a request
# refused for its rate spends no daily budget. Over either -> 429 (rate_limited / daily_limit_reached)
# with Retry-After and Cache-Control: no-store. An image Cloudflare or the browser keeps never reaches
# the server and costs nothing. Both are read again on every request (no restart); 0 switches either off.
# Why: without a limit one client can pull a library's images in bulk through the proxies. The
# defaults sit well above the heaviest day and minute measured for a reader in a browser.
IMAGE_PROXY_DAILY_LIMIT=6000          # per-address image requests in a trailing 24 h, ONE budget across the routes
                                       # above (its own, not SEARCH_API_DAILY_LIMIT): twice the heaviest reader's day.
                                       # Before lowering it, measure the heaviest readers' days: a reader's
                                       # search-result and shelf thumbnails count too
IMAGE_PROXY_MINUTE_LIMIT=1000         # per-address image requests in a sliding minute; above any reader's minute
                                       # (thumbnails arrive faster than a bulk client's pulls), so it stops bursts only

# The Bodleian's images (2026-12-16; web-only, shared/bodleian_images.py; GS-255). The website's
# server is GenizahSearch's ONE client of hebrew.bodleian.ox.ac.uk: readers' browsers load
# /api/bodleian_image/<full|thumbs>/<file> and the desktop asks the website for the same path.
# It names itself (User-Agent "GenizahSearch/<version> (+https://genizahsearch.com; <contact>)",
# no Referer), keeps every image on disk so it asks once, counts each day's requests
# (requests_by_day.json beside the images; scripts/bodleian_requests.py prints them by month),
# and stops asking after a refusal. Why: since 2026-09 the host sits behind an Anubis bot check;
# these are what the Bodleian is promised in return for letting this one client through. The
# rate settings are per server process. Raising them breaks that promise: ask the Bodleian first.
BODLEIAN_CONTACT=                     # an e-mail address or https URL added to the User-Agent; set it on the
                                       # server, never in the code. Anything else is left out
BODLEIAN_MIN_INTERVAL=1.0             # seconds between two requests to the Bodleian (at most one a second)
BODLEIAN_MAX_CONCURRENT=2             # requests to the Bodleian at once
BODLEIAN_MAX_WAIT=3                   # a request that would wait longer in all (a place, its turn, the gap)
                                       # is not made; 0 = never wait (the reader
                                       # gets 503 + Retry-After and the viewer's Bodleian link). On the
                                       # website the host queue (UPSTREAM_HOST_QUEUE_WAIT) comes first
                                       # and is not counted here
BODLEIAN_PAUSE=900                    # seconds with no request after a refusal: the bot check's page, 401, 403,
                                       # 429, 5xx (a longer Retry-After, in seconds or as a date, wins, up to
                                       # 7 days); a timeout pauses 60 s. Kept across a restart
                                       # (paused_until.json beside the counts)
BODLEIAN_IMAGE_CACHE_DIR=             # the images, their counts and the pause; unset = <root>/cache/bodleian
                                       # (shared/data_location.py), else cache/bodleian beside the code
BODLEIAN_IMAGE_CACHE_MAX_BYTES=21474836480  # 20 GB; the least recently read go first. Both folders hold
                                       # 20,554 files each (oxford_full_db.json). 0 = keep no image (each view
                                       # asks); the counts are still kept

# Reconnect backoff (2026-10-21; web-only, web/reconnect_backoff.py)
# A restart drops every open tab's socket; when the server is back, each tab's handshake carries
# a client id the new process never had, NiceGUI refuses it and nicegui.js reloads the page AT
# ONCE -- every tab inside one 5 s window, each a full page build on the one event loop, and the
# saturated server's late answers ("timeout") reload them again. nicegui.js cannot be changed
# (immutable cached URL), so web/static/js/reconnect_backoff.js runs in <head> before socket.io:
# it delays the reload for a refused handshake or a second timeout by base * 2^n (n =
# consecutive reloads of that tab, in sessionStorage), jittered x0.5-1.5, and a hidden tab waits
# until it is viewed. NiceGUI's first timeout (its switch to long polling) passes at once, a
# refusal is never dropped, and a reconnect cancels a pending timeout reload. The server counts what it refuses: /_internal/memstat
# `handshakes` (web/framework_patches.py::_patch_handshake_counter; >30 unknown clients in a
# minute logs one "reload burst" warning). Independent of POSTHOG_API_KEY.
RECONNECT_BACKOFF_ENABLED=1           # 0/false serves no snippet: NiceGUI reloads at once again
RECONNECT_BACKOFF_BASE_MS=1500        # first reload wait, ms (doubles per consecutive reload)
RECONNECT_BACKOFF_CAP_MS=60000        # the exponential's cap, ms; the jitter spreads around it, so the
                                       # longest wait is 1.5 x this
RECONNECT_DELAY_MAX_MS=0              # socket.io's reconnectionDelayMax, ms; 0 keeps socket.io's 5000.
                                       # Keep any value well below RECONNECT_PAGE_KEEP_SECONDS: a
                                       # retry after it finds the client deleted, and the page reloads

# Coming back to a page (2026-12-11; web-only). A visitor away from a tab for more than 30 s (a
# laptop that slept, a phone, a tab the browser froze) came back to NiceGUI's "Connection lost"
# card and then a reload: NiceGUI deletes a page reconnect_timeout seconds after its socket
# drops, and refuses the browser that returns later. Three things changed, each on its own:
#  - the page is KEPT longer (web/framework_patches.py::_patch_page_keep). Not by raising
#    NICEGUI_RECONNECT_TIMEOUT: NiceGUI derives the socket's ping from that (interval 0.8 x,
#    timeout 0.4 x), and at 300 an idle socket is pinged every 240 s -- longer than a proxy keeps
#    an idle connection -- and a dead one is noticed minutes late. The cost is memory: a kept page
#    held about 2.1 MB here (measured: 160 pages, RssAnon +336 MB), and a page the visitor
#    navigated away from is kept as long. So at most RECONNECT_PAGE_KEEP_MAX pages wait at once;
#    past that a page whose socket drops gets the 30 s rule again. A page a crawler or an
#    automated browser asked for goes 5 s after its socket drops (CRAWLER_PAGE_SECONDS, no
#    setting), and one for a crawler taken never to open a socket (Meta's, ElevenLabs',
#    web/crawler_visibility.py::never_connects_user_agent) 5 s after it is sent, not at NiceGUI's
#    60 s: crawlers dropped about a page a second, kept all 200 places full, and garbage
#    collection over their pages stopped the process for 3-4 s every ~24 s, then with the 30 s
#    rule 1.8-2.3 s every ~14 s (2026-12-13). /_internal/memstat shows `page_keep` (seconds, max,
#    waiting, crawler_seconds, crawler_pages_not_kept, crawler_pages_dropped_unconnected);
#  - the reconnect script retries at once when the tab is viewed again or the network is back,
#    where socket.io waits out its 1-5 s schedule (measured: up to 3.4 s before, under 0.1 s
#    after; behind an attempt left hanging on a dead websocket, 20.3 s before);
#  - the card is one small line in the theme's colours, shown after 5 s and in Hebrew on a Hebrew
#    page (web/static/common.css, web/connection_notice.py; no setting).
# A restart still reloads every open page: its state lived in the process that ended.
RECONNECT_PAGE_KEEP_SECONDS=300       # how long the server keeps a page whose socket dropped; never
                                       # below NICEGUI_RECONNECT_TIMEOUT. 0 = NiceGUI's own rule (30 s)
RECONNECT_PAGE_KEEP_MAX=200           # pages that may wait at once before the next get the 30 s rule:
                                       # about 2.1 MB each, so 200 is about 420 MB at the worst
RECONNECT_WAKE_ENABLED=1              # 0/false: socket.io's own schedule retries, as before
NICEGUI_RECONNECT_TIMEOUT=30          # ui.run(reconnect_timeout=...): the socket's ping follows it
                                       # (24 s interval, 12 s timeout). Leave it; see above

# Deploy (deploy.sh, on the server; read from the shell that runs it, never by the app). deploy.sh
# waits for GET /healthz (web/health.py) after the restart and records the running revision only
# when it answers ok. Exit codes are listed at the top of deploy.sh; tests/test_deploy_pinned.py.
# The procedure is in the deployment guide kept in the private repository.
GENIZAH_PORT=8081                     # also the web app's own port (web/main.py APP_PORT; in dev the
                                       # next free one above it). deploy.sh asks this port: GENIZAH_PORT
                                       # in its shell, else the service's own setting, else 8081.
GENIZAH_DEPLOY_HEALTH_TIMEOUT=300     # seconds deploy.sh waits after the restart for /healthz to answer
                                       # ok; then exit 4. Ok needs the engine started AND libraries.csv fully
                                       # loaded, which the web reads in the background after that. Raise it
                                       # if a restart takes longer.
GENIZAH_DEPLOY_HEALTH_INTERVAL=2      # seconds between two asks; each round also checks that the
                                       # service is running, and a stopped service ends the wait at once.
GENIZAH_DEPLOY_RESET_TIMEOUT=120      # seconds for `git reset --hard` (and for the restore of the old
                                       # commit after a failed one); killed after it, then restored.
GENIZAH_DEPLOY_RESTART_TIMEOUT=180    # seconds for the service restart; exit 1 after it.
```

**Operational note — two PostHog drop counters:** The app runs TWO PostHog
queues — `web/api_hardening.py` keeps its own queue (for `search_api_request` events) and
`shared/posthog_server.py` runs a separate queue for breaker telemetry (`nli_breaker_opened` /
`nli_breaker_closed`). At deploy time, monitor BOTH `web.api_hardening.get_dropped_event_count()`
AND `shared.posthog_server.get_dropped_event_count()` — growth in EITHER signals queue saturation.
The two-queue split is intentional: refactoring `web/api_hardening`'s
queue would break 5 existing test monkeypatches that target `web.api_hardening._event_queue`
directly.

# Telemetry guard (2026-11-03)
# GENIZAH_TELEMETRY_FORCE=1   # desktop only: deliver telemetry from a run FROM SOURCE
#   (`python genizah_app.py`). Unset (the default), a non-frozen desktop run blocks every
#   PostHog delivery path -- queue, crash path, self-test -- even with POSTHOG_API_KEY in
#   .env, so a developer is not counted as a user or a crash. The frozen .exe is unchanged.
#   pytest never sends: tests/conftest.py blanks POSTHOG_API_KEY for the whole process and
#   scripts/run_local_tests.py does the same for its child processes; a test that exercises
#   delivery must install its own fake key. Web is unaffected.

# Server error tracking (2026-12-13; web-only, web/error_tracking.py)
# The web server's unhandled Python exceptions go to PostHog error tracking as `$exception`
# events (`$exception_source=server`, `$lib=posthog-python`, distinct_id `web-server`), through
# shared/posthog_server.py's queue -- the ASGI middleware (pages and /api), NiceGUI's
# app.on_exception, the asyncio loop handler and threading.excepthook. Sent only with
# POSTHOG_API_KEY set AND once the process has answered a request under a public host name
# (nginx passes `Host: genizahsearch.com`; a local run sees localhost, a machine name or a
# private address, so it never sends -- a tunnel to a dev machine would). One event per
# fingerprint per 10 minutes, at most 500 a UTC day (DAILY_CAP: under 16K a month).
POSTHOG_SERVER_EXCEPTIONS=1           # 0/false/off stops them; nothing else changes

# What's New before a release (2026-12-25; both apps, shared/whats_new_tour.py::preview_version)
# GENIZAH_WHATS_NEW_PREVIEW=13.0.0   # show the coming release's stops (NEXT_WEB / NEXT_DESKTOP in
#   shared/whats_new_stops.py) as if that version were out, to read their texts and take the tour in
#   the running app before scripts/bump_version.py. What a reader has seen is neither read nor
#   written while it is set. On the website it works only for a request to localhost, so a value
#   left on the server shows readers nothing. Anything but X.Y.Z is ignored.
