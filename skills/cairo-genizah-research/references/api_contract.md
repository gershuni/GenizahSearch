# GenizahSearch API notes for research agents

Read this when interpreting responses or configuring parallels. Full maintained
reference: https://github.com/gershuni/GenizahSearch/blob/master-main/docs/SEARCH_API.md
Interactive schemas: https://genizahsearch.com/api/docs

## Requests

- POST /api/search: `query`, `search_mode` (exact, variants, fuzzy, responsa,
  title, shelfmark, catalog), `limit`, optional `gap`, `filters`, `responsa_options`,
  `sources`, `near_spellings`, `include_translations`, and `cursor` (the previous
  page's `next_cursor`, unchanged, with the same body; only `limit` may change).
  Use search.py or stage.py; parallels uses `mode`, not `search_mode`.
  `variants_extended` (the website's Extended level) runs only as a background job
  (`POST /api/search/jobs`; synchronous: 400 `background_job_required`), which these
  scripts do not use. `title` searches catalogue titles, not text; `shelfmark`
  matches the beginning of a shelfmark, in shelfmark order: compare each result's
  shelfmark with the one asked for. `gap` must be 0 for title, shelfmark, catalog,
  and at most 10 for exact, variants, fuzzy; responsa takes any gap.
  `responsa_options` (responsa only): `variants`, `ja` (Judeo-Arabic),
  `flex_spacing`, `bidirectional`, all false by default.
- `filters` (search and parallels; unknown keys 400 `invalid_request`, unknown
  values 400 `unresolvable_filter_value`): `library` (codes such as CUL, JTS) with
  `library_filter_mode` (`include` default, `exclude`); `domains`, `authors`,
  `works` (FJMS labels); `criteria` (manuscript features, below); `materials`
  (catalogue values such as Paper, Vellum) and `date_from` / `date_to` (years CE of
  the period of copy), which are read as `criteria.material` / `criteria.period`.
- GET /api/browse: `sys_id` is required (`locator.sys_id`, digits only; a
  shelfmark is a 400 whose message gives `/manuscript?shelfmark=`). Name the page
  with `uid` (a page's, `IE<N>_P<M>_FL<K>` with M >= 1, surrounding spaces ignored;
  any other is 400 `locator_conflict`: use the result's `p_num` and `volume_ie`),
  or `p_num` (1-based) with `volume_ie`, or `fl_id`; none opens page 1.
  `version` reads a scholarly edition. `text_cap` (100..10000, default 4000) caps
  the text. Use browse.py, with `--text-cap 10000` for detailed reading. Do not
  construct UIDs from shelfmarks: copy them.
- GET /api/capabilities: check `search_modes` (catalog is listed only where served),
  `features.passage`, `features.passage_multi_witness`, `parallels.methods`,
  `parallels.max_witnesses`, and live `limits` (including
  `daily_requests_per_address`) and `timeouts`.
- GET /api/criteria: the manuscript features `filters.criteria` accepts (criteria.py).

## Letter-level parallels

POST /api/parallels:

```json
{"method":"passage", "text":"Text to match"}
```

CLI: `python scripts/parallels.py --method passage --text-file passage.txt`.
The text limit is 20,000 characters. The index covers Genizah transcription data,
not the user's local library. Passage tolerates recognition noise and changed line
breaks. Do not send nondefault chunk_size, mode, max_freq, or boundary_mode.
They have no letter-level equivalent. A 503 passage_unavailable is an unavailable
engine, not zero results; never silently substitute chunk matching.

For several witnesses of ONE work, replace text with a witnesses array:

```json
{"method":"passage", "witnesses":[
  {"label":"A", "text":"First witness"},
  {"label":"B", "raw_header":"EXACT_HEADER_FROM_A_RESULT"}
], "sort":"fused"}
```

Each witness has exactly one of text or raw_header. Use actual returned headers,
not invented locators. Do not concatenate witnesses. `sort` requires witnesses;
choices are fused, best_match, witness_count. The server validates count and cost
limits. CLI accepts the array alone in `--witnesses-file witnesses.json`.
Multi-witness results may include `witness_fusion` with witness_count,
witness_ids, fusion_score, and best_witness_score.

## Legacy word chunks

`--method chunk` is the script's compatibility default. It accepts chunk_size
(2–20, default 5), mode (exact, variants, fuzzy), max_freq, and boundary_mode
(full, boundary, combined). `max_freq` is a document-count cutoff, not a ratio;
values >=50 cannot filter the engine's top-50 per-chunk retrieval.

## Response interpretation

Search and parallels return source, generated_at, results, count, total,
warnings, and request (effective options, not a literal input echo). Browse
instead has locator, text, text_source, text_truncated, metadata, and image;
it has no results/count/request. Search also has `next_cursor` (null when no later page
can be read) and `request.offset` (the position of the first result in the whole list).
Search results come in the server's order, which `score` does not always follow: with
the scholarly editions it is a fusion of two indexes' ranks, and title, shelfmark and
catalog results have score 0. Library attribution is `library: {code, name}`
on search, parallels and browse alike; a search or parallels result has no
`metadata` key (domains and dating are top-level). Image URLs can be relative to
the API base. A result locator has three keys (`sys_id`, `volume_ie`, `p_num` as a
string); `uid` may be null, then browse with `p_num` and `volume_ie`. A null `uid`
can mean a match the server could not place on a page, `locator` then being the
manuscript's first page: cite that page only if its text holds the match.

Parallels results include shelfmark, locator, score, snippet, and matches.
Each match includes chunk_index, source_chunk_text, manuscript_snippet, score.
Passage matches are contiguous spans; score counts matched query letters, not a
probability. Do not compare passage scores with chunk scores. Inspect all returned
rows/pages relevant to a grouped result. Count and total are equal for parallels,
and do not represent a complete census. `filtered` holds demoted results, including
apparent duplicate photography, and should not be ignored when tracing witnesses.

Warnings can be strings OR objects. Important warnings:

- passage_results_truncated: candidate/verification budget hit. Report it; neither
  zero results nor a small list proves that no other parallels exist.
- truncated_to_200: only the top 200 manuscript groups returned.
- results_cut_off (search, parallels): the result may be incomplete; more may exist.
  Search: the candidate limit or the 3-minute time limit of a background job was
  reached; `total` is a lower bound, not the number of matches. Parallels: a
  background job reached the time limit and returned what it had found. Say so when
  reporting a count or a list of witnesses.
- paging_depth_reached (search): this page reaches `limits.search_max_depth`, the
  deepest a cursor goes, and more results matched: no `next_cursor` is given.
- query_downgraded: <message> (responsa): the server narrowed the query, e.g.
  turned off an option (`request.responsa_options_effective` shows which) or cut a
  `*` word's list. Report the message.
- shelfmark_searched_as (shelfmark): the shelfmark as sent found nothing; these are
  the results for the spelling named in `searched_as`.
- duplicate_photography_demoted: apparent copies of the same photographed page.
- passage_text_lookup_failed: `count` matched rows were dropped because their text
  could not be read; the list is incomplete by that many.
- witness_ref_unresolved / witness_duplicate_skipped: some input witnesses skipped.
- sort_not_applied: too few witnesses resolved to apply fusion ordering.
- text_shorter_than_chunk_size (chunk method): fewer words than chunk_size; the
  whole text was searched as one shorter chunk (see effective_chunk_size).
- text_too_short (chunk method): under two words, nothing was searched. An empty
  result here says nothing about whether parallels exist.

`text_source` is one of seven values: `pgp_transcription` (a PGP edition; credit
`metadata.pgp.transcription_source`), `snippet` (part of the automatic
transcription), `none` (no text), `fgp_edition` / `pgp_edition` (a scholarly
edition named by browse `version=`, whole; the envelope adds `edition: {kind, id,
version, credit, page_identified, relation, language}`, and `credit` is
`{en, he}`; this `page_identified` is true only when the index places the whole
text on one named page, false when it places the text over several pages, only in
part, or not at all, even where the page asked for holds the match: the search
item's own `page_identified` says where the match is), and `fgp_translation` / `pgp_translation` (a translation named by
`version=`, whole: a modern translation, not the manuscript's words; same
envelope, `relation` `translation`). The first and the edition values are full
text; a translation gets its own annotation; snippet and none get the honesty
annotation. Use
`format_output.honesty_annotation(response)` in research notes for API-derived
quotations. A nontruncated snippet is not automatically a scholarly transcription.
Describe any additional image checking separately; do not claim independent
palaeographic decipherment when merely editing automatic output.

## Scholarly editions (`sources`, `version`)

Only where the server searches the FGP and PGP editions; elsewhere a text search
reads the automatic transcriptions alone (see the errors and warnings below).

- Search `sources`: `all` (automatic transcriptions, editions and, where the
  server holds them, the FGP and PGP translations; the default there),
  `editions`, `editions_translations`, `translations` (the translations only),
  `automatic`. Any but `automatic` with title, shelfmark or catalog is 400
  `invalid_combination`. `request` echoes `sources` and `sources_effective`.
- With editions each result is one page and adds `sources` (`automatic`,
  `fgp_edition`, `pgp_edition`, `fgp_translation`, `pgp_translation`, in rank
  order, a translation after every transcription), `page_identified`, `edition`
  (`{kind, id, version, sys_id, located, cross_page, credit, relation,
  language}`, null when the automatic transcription leads; `relation` is
  `edition` or `translation`, `language` a translation's language) and `members` (every matching text of the page,
  best first, each `{source, uid, locator, snippet, match_terms, edition}`). An
  edition hit whose page could not be named has `page_identified: false`, its own
  uid (not a page's: browse it with `sys_id` and `version` alone) and
  `locator.p_num` null.
- Browse `version=fgp:<id>` / `pgp:<id>` (a result's `edition.version`, with that
  result's `sys_id`): the edition's own text. Without uid/p_num/fl_id, the
  edition's page, or page 1 with warning `page_not_identified`.
- A translation is a modern rendering of the manuscript, not its text: a result
  whose `sources` are all translations is not evidence that a phrase is in the
  manuscript. Browse `version=` reads a translation too (`text_source`
  `fgp_translation` / `pgp_translation`); credit its translator (`edition.credit`).
- Errors: 400 `editions_unavailable` (`sources="editions"` or `version=` where the
  editions are not searched), 400 `translations_unavailable`
  (`sources="translations"` where the translations are not searched), 404
  `edition_not_found` (no such edition of that manuscript). Warnings:
  `editions_unavailable` (`sources="all"` answered from the automatic
  transcriptions), `translations_unavailable` (`sources="editions_translations"`
  answered from the editions alone), `editions_skipped` (the editions could not
  be searched this time).

## Catalogue search (`search_mode="catalog"`)

Searches the catalogue records' text, not the manuscripts': FJMS titles,
descriptions and full entries, PGP descriptions, library titles, Hebrew and
English, with automatic translations. Every word must be in one record; quoted
words are a phrase; Hebrew words also match after the common prefixes. One result
per manuscript, titles first, original text before translation. Each adds
`catalogue_source` (`fjms`, `pgp`, `libraries`), `catalogue_field` (e.g.
`FreeDesc`, `RunningTitle`, `description`, `title_en`), `automatic_translation`
and `near_spelling`. **A catalogue hit says what a catalogue calls a manuscript,
never what it reads.**

- `near_spellings` (catalog and title; default false): Hebrew plene/defective,
  Latin-letter words one letter different from five letters, two from nine.
  Catalog: only spellings the catalogue holds; manuscripts found only through one
  come last with `near_spelling: true`. Title: each word found on its own.
- `include_translations` (catalog only; default true): false leaves the automatic
  translations out.
- Either outside its modes: 400 `invalid_combination`. Where not served (absent
  from capabilities `search_modes`): 400 `catalog_unavailable`.

## Manuscript features (`filters.criteria`, `GET /api/criteria`)

`GET /api/criteria` (no parameters; criteria.py) lists sections (`period`,
`language`, `script`, `vocalization`, `columns`, `lines`, `status`, `material`,
`attributes`, `measured`), each criterion's `key`, `kind` (`list` / `range`),
`sources` where it has two, `available`, and every list value with corpus counts.
Send `value`, not a label. First call after a server restart can take ~20 s; 503
`filter_vocabulary_unavailable` until the list is built. Own rate-limit bucket.

`filters.criteria` (search and parallels): one entry per key, ANDed together and
with other filters. Lists `{"values": [...], "mode": "only"|"except", "source"}`
(`_none` = not recorded; `except` includes unrecorded unless `_none` is listed);
ranges `{"min", "max", "not_recorded", "source"}`. `source` (`either` default,
`catalogue`, `measured`) only where the criterion lists `sources`. Measured
conditions must hold on one photographed page. Errors: malformed entry 400
`invalid_request`; unlisted value 400 `unresolvable_filter_value`; `materials` or
`date_from`/`date_to` beside `criteria.material`/`criteria.period` 400
`invalid_combination`; a criterion the server cannot answer (or any, just after a
restart) 503 `filter_unavailable`. A request is never run without a filter it
asked for.

## Limits

Per-minute buckets per address, one per endpoint (search, browse, parallels,
capabilities, criteria; default 120/min each; scripts pace at 96). On top, a
trailing-24-hour budget per address shared by search, browse and parallels
(default 2,000; `limits.daily_requests_per_address`), and a separate one for
manuscript details (2,000; the plain `/manuscript` record page spends it too).
Every request that reaches the check counts, including one later refused as
invalid (400) or busy (503). Over it: 429 `daily_limit_reached` with `Retry-After`
up to 86,400 s. Pacing cannot get around it: stop and report. Concurrency: 503
`search_busy` (exact, title, shelfmark, responsa, catalog), `heavy_search_busy`
(variants, fuzzy, chunk parallels), `passage_search_busy`, each with `Retry-After`.

## Errors and network access

Errors usually return `error: {code, message}`; edge proxies may return non-JSON
bodies. Scripts handle JSON decoding failure and retain HTTP status in the message.
Common errors: rate_limited, daily_limit_reached, search_busy, heavy_search_busy,
passage_search_busy, core_timeout, research_worker_stopped, invalid_request,
invalid_combination, limit_too_high, unresolvable_filter_value, invalid_cursor,
cursor_mismatch, cursor_expired (409: start again without a cursor), paging_interrupted
(503, Retry-After: send the same page again),
manuscript_page_not_found, locator_conflict, edition_not_found,
editions_unavailable, translations_unavailable, catalog_unavailable,
background_job_required,
passage_unavailable, passage_multi_witness_unavailable, passage_option_unsupported,
filter_unavailable (503: valid filters could not be applied; the request was not
run without them -- no Retry-After; retry later or send it without filters).
search.py refuses the server's cross-field combinations locally (code
invalid_combination) before sending, since a refused request still spends daily
budget. The full list is SKILL.md's error table and docs/SEARCH_API.md.
Report failures and continue independent work without automatic retry loops. The
exception is a busy answer (search_busy, heavy_search_busy, passage_search_busy;
research_queue_full and research_jobs_busy for background jobs): nothing was
started, so wait its Retry-After and send the same request again, at most twice.
Retry-After can accompany 429 or 503. Scripts self-throttle each endpoint.
Chunk requests allow 130 seconds for the documented 110-second server ceiling;
passage's documented ceiling is 30 seconds. Live capabilities may differ.

## Manuscript details (catalog, bibliography, credits)

`details.py` calls `GET /api/chatgpt/manuscript-details`. This URL is usable by
ordinary HTTP clients; no ChatGPT account is required. A server that does not
serve it answers 404: that is not an empty result.

Required: `--sys-id` copied from a search/browse result and `--section`:

- `fjms_catalog`: structured catalog detail and record/source associations.
- `fjms_bibliography`: publication references, mention type, page/volume details.
- `fjms_catalog_refs`: catalog references.
- `nli_catalog`: cached MARC catalog fields.
- `nli_bibliography`: raw cached MARC citations.
- `pgp_sources`, `fgp_sources`: edition/translation credits and scope; no full text.

Returns `sys_id`, `section`, `provider`, `availability`, `generated_at`, `snapshot`,
`offset`, `returned`, `available`, `next_offset`, `records`, and `warnings`. Unlike
the main endpoints, there is no schema_version/results/count/total. Record fields
vary by source; preserve them. `available` is a local section count, not a census.
Availability is local_records/local_cache/unavailable/not_cached. In particular,
NLI missing cache means no local information, not no bibliography; no remote
fetch is triggered. Legacy lookup failures can also produce empty lists.

One invocation fetches one page (at most ten records, bounded bytes). Use
`--offset NEXT_OFFSET --snapshot RETURNED_SNAPSHOT` for the next page and stop at
null. Snapshots last at most ten minutes and can be evicted sooner. On 409
`details_expired`, restart at offset 0 without snapshot; do not mix versions.
For 503 `details_pending` or `details_busy`, honor retry_after before repeating
the request. Pending work is shared. For 429 also honor retry_after. Oversized
sections/records fail with details_too_large; use the website instead of retrying.
The script preserves HTTP status and Retry-After in error.http_status/retry_after,
including non-JSON failures, and never automatically retries or fetches all pages.

Use browse metadata.pgp.transcription_source/doc_relation for its selected PGP
text. Source lists cover the manuscript: match pgpid/page_info/folio scope before
assigning a particular scholar's credit. Bibliography entries are research leads,
not proof that the exact passage was published.
