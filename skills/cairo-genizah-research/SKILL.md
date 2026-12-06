---
name: cairo-genizah-research
description: |
  Research Cairo Genizah manuscripts. Drives genizahsearch.com APIs to find candidate
  witnesses for a phrase, piyyut, responsum, letter, or composition with browse-grounded
  justifications and honest reporting of partial evidence. Use when the user asks about
  Cairo Genizah manuscripts, medieval Hebrew or Judeo-Arabic texts, shelfmarks (T-S, ENA,
  JTS, Halper, Mosseri), or wants to find parallels to a piyyut/responsum/document
  fragment. Produces a tiered ranked list (Tier A = matches multiple distinctive phrases,
  B = two phrases, C = one) with browse text, library attribution, and image URL where
  available.
---

# Cairo Genizah Research

You drive a research workflow against the GenizahSearch APIs to find candidate
witnesses for Hebrew / Judeo-Arabic medieval manuscripts. The skill targets Claude
Code (or Claude Desktop with code execution + network) — see "Runtime and
installation" below.

## When to use

Trigger this skill when the user:
- Asks "find Genizah manuscripts containing X" or "where is this piyyut attested"
- Pastes a piyyut, responsum, or letter and wants parallels
- Asks about a specific shelfmark (T-S, ENA, JTS, Halper, Mosseri, etc.) and wants context
- Wants to enumerate witnesses to a known composition

Do NOT use this skill for general Hebrew translation, modern Hebrew text, or
non-Genizah biblical/talmudic queries.

## Runtime and installation

Use an agent with Python 3.10+, `requests`, file access, and outbound HTTPS to
`genizahsearch.com`. No local corpus, desktop application, or API credentials are
required for the public open endpoint. Claude Code and Codex can run the scripts.
Claude web/Desktop also need code execution and permitted network access; test
connectivity in the actual account. API-hosted runtime capabilities vary.
Read [README.md](README.md) for installation. Resolve scripts relative to this
installed SKILL.md, without assuming a checkout or Claude-specific variables.

**Other ways in, no scripts needed.** One manuscript can be read as plain HTML;
`https://genizahsearch.com/llms.txt` lists the addresses:
- `https://genizahsearch.com/manuscript?shelfmark=<shelfmark>`: exact lookup.
- `/manuscript/<sys_id>`: the record (identification, catalogue, bibliography,
  pages, images), with the manuscript's numbers in the printed catalogues
  ("Catalogue references") and, for an Oxford leaf, its part in the Bodleian
  catalogue and its Neubauer - Cowley number, each only where recorded: the page
  says when there is none, or "Could not be read just now." Report a missing one
  as missing, never as present.
- `/manuscript/<sys_id>/page/<uid>`: the texts of one page that the website's
  version chooser offers (the Princeton Geniza Project's and the Friedberg Genizah
  Project's editions and translations, then the automatic transcription), each
  with its credit. When a project's texts could not be read, the page still
  answers, names that project with "Could not be read just now." and shows none
  of its texts: say the page's texts are incomplete, or ask again later.
- `/manuscript/<sys_id>/text`: the whole manuscript's text. The scholarly texts
  come each once and whole, then the automatic transcription page by page. It
  shows 50 entries at a time, each a scholarly text or one page (a page with no
  automatic text is an entry too, saying so), continued with `?from=<n>` (the
  page links the next address). When a source could not be read it answers 503
  with `Retry-After`, never a partial page: wait and ask again.

On the last two, each text is cut at 10,000 characters (the page says so) and
costs one `/api/browse` request on the API's counters (the browse limit and the
daily budget shared with search and parallels). A caller short of requests gets
the texts it has requests for. The page does not say which texts it left out:
one page's page gives how many more were not shown, the whole text stops with
the numbers of the entries not yet shown and their address, each with the
reason. Report that count or range, and the reason, as not read; never guess
which editions it covers. A text that is not the page's alone says so: a join's
text (Princeton gives one text for a document of several fragments, and the page
names them), a whole document's or manuscript's text, or the part of a longer
text given for this page. Carry that statement into the report; never present a
join's text as one fragment's, or a whole document's as one page's.

A client with MCP can use the server at `https://genizahsearch.com/mcp` for the
same research without scripts. Use these when the runtime cannot run Python.

## Configuration

| Variable | Default | Purpose |
|----------|---------|---------|
| `GENIZAH_API_BASE` | `https://genizahsearch.com` | Base URL for all API calls. |
| `GENIZAH_TOP_N` | `10` | Top-N candidates to drill via /api/browse (bounded [1, 25]). |
| `GENIZAH_SKILL_REQ_PER_MIN` | `96` | Throttle ceiling per endpoint bucket. |
| `GENIZAH_SKILL_BURST` | `5` | Token-bucket burst capacity. |

**API Documentation:** Full public API reference at [public API guide](https://github.com/gershuni/GenizahSearch/blob/master-main/docs/SEARCH_API.md) · Interactive: [genizahsearch.com/api/docs](https://genizahsearch.com/api/docs)

**Precedence:** the `GENIZAH_API_BASE` environment variable overrides `--base-url`,
which overrides the default (`https://genizahsearch.com`). While the variable is set,
every script ignores `--base-url`; unset it to use the flag. `scripts/smoke_test.py`
prints the base URL in effect. When both are set, say in the report which server
answered.

## Workflow

1. **Decide entry point based on input shape:**
   - Multi-line text > 200 chars (a piyyut stanza, document body) → composition
     search → use `scripts/parallels.py --method passage` (letter-level).
   - Otherwise → text query → use `scripts/stage.py` (staged phrase discovery).
   - User explicitly asks for a shelfmark resolution → use `scripts/search.py`
     with `--search-mode shelfmark`. It matches the **parts typed, in order**, with
     other parts allowed between them and the last one matched as a beginning
     (`T-S NS J22` finds `T-S NS J220` to `T-S NS J229`; `T-S 12` finds
     `T-S 12.123` and also `T-S AS 100.12`), in shelfmark order, the one asked for
     first when it exists: pick the exact shelfmark from the results by comparing
     each result's `shelfmark` with the one asked for.
   - `--search-mode title` searches **catalogue titles**, not the text: a poem's
     or a letter's opening words are searched with `exact` or `variants`.
   - What a catalogue says about manuscripts (a scribe, a place, a subject, an
     English description) → `--search-mode catalog` (see "Catalogue search").
   - Search levels: `exact` (whole words as typed), `variants` (the website's
     Basic level), `fuzzy` (near spellings; slowest). The Extended level
     (`variants_extended`) runs only as a background job, which these scripts do
     not use; the Maximum level is not offered. Say so if the user asks for them.

2. **Staged phrase discovery (text queries):**
   - Extract 2–4 distinctive phrases from the user's query. Choose phrases that
     are unusual enough to discriminate (avoid stopwords, very common
     expressions). For Hebrew/Judeo-Arabic, include rare orthography variants
     where applicable.
   - Run `python scripts/stage.py --phrase "P1" --phrase "P2"
     --phrase "P3" --search-mode exact --limit 50`. The script fans out one
     /api/search call per phrase, merges by uid (by `locator.sys_id` for title,
     shelfmark and catalog results, whose uid is empty), assigns Tier A/B/C (T: matched only in a translation), and
     emits JSON to stdout. A text match the server could not place on a page
     (`uid` null) stays its own candidate, never merged with another.
   - If the user has a Responsa-corpus query, use `--search-mode responsa` and
     optionally pass `--responsa-options-json '{"variants":true,"ja":true}'`.
   - The output keeps each phrase's `warnings`. `results_cut_off` means the search
     stopped early (its candidate or time limit) and more may exist: `total` is
     then a lower bound. Say so when reporting a count or a list of witnesses.
   - A phrase with more results than the page holds is listed under `more` with its
     `next_cursor`. For the next page run `scripts/search.py` (or `stage.py` with that
     one `--phrase`) with the same options and `--cursor <next_cursor>`; each page is
     one request. Pages stop at `limits.search_max_depth` results (warning
     `paging_depth_reached`). On `cursor_expired` start that phrase again without a
     cursor.

3. **Top-N drill-down (default top 10):**
   - Take the first `GENIZAH_TOP_N` (default 10) merged candidates.
   - `--sys-id` is always required (`locator.sys_id`, digits only); copy every value
     from the result. Page numbers are 1-based. Never invent a UID from a shelfmark.
     `--uid` takes only a page's uid, `IE<N>_P<M>_FL<K>`; browse.py refuses any
     other, as the server does. By the kind of result:
     - A page (`uid` `IE…_P…_FL…`): `python scripts/browse.py --sys-id <SID> --uid <UID>`.
       A result whose `uid` is some other id: `--p-num <N> --volume-ie <IE>` from its
       `locator`.
     - A title, shelfmark or catalog result (`uid` empty) names only the manuscript:
       `--sys-id <SID>` alone opens its first page.
     - A text result with `uid` null: `--sys-id <SID> --p-num <N> --volume-ie <IE>`.
       That page may only stand in for a match the server could not place on a page
       (`locator` is then the manuscript's first page). If the browsed text does not
       contain the matched phrase, do not cite it as evidence: ground the
       justification in the search `snippet` alone and say the page was not identified.
     - An edition or translation result (see "Scholarly editions"): `--sys-id <SID> --version
       <edition.version>`, adding `--uid <UID>` only when `page_identified` is true and
       the uid is a page's. Without it the page is the edition's own, or page 1 with
       `page_not_identified` (when `page_identified` is false the uid is the edition's).
   - The browse response carries `text`, `text_source`, `library`, `metadata`
     (PGP/FJMS/NLI), and `image` (url, sources). The skill MUST handle errors per
     "Error handling" below — do not crash on a single failed candidate.

4. **Compose justifications GROUNDED IN BROWSE TEXT:**
   - For each successful candidate, write a 1–2 sentence justification that
     cites specific words/phrases from the browse `text` field.
   - **CRITICAL:** if `text_source` is `snippet` or `none`, the
     justification MUST be solely about how the matched phrase appears in the
     snippet — never invent surrounding context. The honesty annotation is your
     safety net but is NOT a license to extrapolate.
   - The skill's `format_output.honesty_annotation(browse_response)` returns the
     exact text to append; ALWAYS append its return value.

5. **text_source values:**
   - The API has seven values: `pgp_transcription | snippet | none | fgp_edition |
     pgp_edition | fgp_translation | pgp_translation`. There is no `'full'` value.
   - Full text, no annotation: `pgp_transcription` (a Princeton Geniza Project
     edition; keep `metadata.pgp.transcription_source`), and `fgp_edition` /
     `pgp_edition` (the scholarly edition named by `--version`, whole; credit it
     with `edition.credit` verbatim).
   - `fgp_translation` / `pgp_translation`: a translation named by `--version`,
     whole, but a modern translation, not the manuscript's words. Never quote it as
     the witness's text or as evidence that a phrase is in the manuscript; use it to
     understand the content, say it is a translation, and credit its translator with
     `edition.credit` verbatim. It gets the annotation
     `"(a modern translation, not the manuscript's words)"`.
   - `snippet` (part of the automatic transcription) and `none` (no text) trigger
     the annotation `"(full text unavailable; based on snippet of N chars)"`.
     Infer nothing unseen; for `none`, report that no text is available.
   - The `_FULL_TEXT_SOURCES` set in `scripts/format_output.py` enforces this
     mapping (an unknown value is treated as a snippet); do not duplicate the check
     in your prose. Disclose `text_truncated`.

6. **Apply known-witness policy if user provided `known_witnesses[]`:**
   - Default policy: `flag` (mark with `known_witness: true`, keep in list).
   - `exclude` policy drops them from output.
   - `scripts/format_output.apply_known_witness_policy(candidates, known_uids,
     policy)` does this. Use `normalize_shelfmark.normalize` to canonicalize
     user-supplied shelfmarks; for shelfmarks that don't match any candidate's
     normalized form, optionally run `scripts/search.py --query "<S>" --search-mode
     shelfmark` (`POST /api/search`; one extra search request per unresolved
     witness, counted in the daily budget).

7. **Render output (Markdown by default):**
   - Pass the enriched candidate list to `scripts/format_output.render_markdown`.
   - End with a summary line: `"Processed N candidates: X succeeded, Y rate-limited,
     Z NLI image unavailable."`

## Error handling

When ANY script invocation returns `{"error": {"code": ..., "message": ...}}`:
- Add a one-line plain-text inline note for that candidate: e.g.
  `"browse failed: rate-limited, retry-after 12s"` or
  `"browse failed: manuscript page not found"`.
- **Busy answers are the exception** (`search_busy`, `heavy_search_busy`,
  `passage_search_busy`, `research_queue_full`, `research_jobs_busy`): the server
  started no search. Wait the `Retry-After` seconds, then run the same script
  again, at most twice; each try spends one request of the daily budget. Still
  busy after that: write the inline note and move on.
- **Do NOT retry** any other error automatically: each script makes one request
  and returns its error.
- **Do NOT crash** the conversation. Continue processing remaining candidates.
- Surface the `Retry-After` value (429 and 503) in the inline note when present.
- Tally success/failure counts for the summary line.
- A failure is never "no matches": report it as a failure.

Error code → plain-text mapping (codes from the server's error list; the
details script's own codes are under "Catalog, bibliography and source credits"):

| Server error code | Inline note |
|-------------------|-------------|
| `rate_limited` | `rate-limited (retry-after Ns)` — N from Retry-After |
| `daily_limit_reached` | `daily request budget for this address reached (retry-after Ns)` — **stop all requests to that endpoint group and report it** (see "Throttle") |
| `search_busy` | `search queue full (retry-after Ns)` — exact/title/shelfmark/responsa/catalog |
| `heavy_search_busy` | `heavy-search queue full (retry-after Ns)` — variants/fuzzy/chunk parallels |
| `passage_search_busy` | `passage-matching queue full (retry-after Ns)` |
| `core_timeout` | `core timeout — search did not finish within the server's limit; narrow the query` |
| `research_worker_stopped` | `the search worker stopped — failed, not zero results` |
| `manuscript_page_not_found` | `manuscript page not found for this locator` |
| `locator_conflict` | `locator validation failed (uid + sys_id mismatch)` |
| `edition_not_found` | `no such edition of this manuscript — take version and sys_id from the same result` |
| `editions_unavailable` | `scholarly editions are not searched on this server` |
| `translations_unavailable` | `the translations are not searched on this server` (`--sources translations`) |
| `catalog_unavailable` | `catalogue search is not served on this server` |
| `background_job_required` | `this level runs only as a background job` (variants_extended) |
| `invalid_request` | `invalid request — server rejected` (also a shelfmark sent as sys_id) |
| `invalid_combination` | `invalid field combination` (e.g. responsa_options with non-responsa mode, near_spellings outside catalog/title, sources with title/shelfmark/catalog) |
| `limit_too_high` | `limit above the mode's maximum` |
| `invalid_cursor` / `cursor_mismatch` | `cursor rejected — send next_cursor unchanged, with the same query and options` |
| `cursor_expired` | `the index changed or the server restarted — start this search again without a cursor` |
| `paging_interrupted` | `this page could not follow the last one (retry-after Ns) — send the same request again` |
| `unresolvable_filter_value` | `unknown filter value — copy values from criteria.py or the API docs` |
| `filter_vocabulary_unavailable` | `filter vocabulary not loaded — try without filters` |
| `filter_unavailable` | `filters could not be applied right now — retry later, or try without filters` |
| `query_required` | `query field empty` |
| `query_too_long` | `query exceeds 1000 chars` |
| `responsa_unsupported_star` | `this * pattern is not searched (a word of * only, or * with punctuation)` |
| `responsa_query_too_large` | `Responsa query expands too far — fewer alternatives or words` |
| `composition_required` | `composition text empty` |
| `composition_too_long` | `composition exceeds 20000 chars` |
| `passage_unavailable` | `letter-level passage matching unavailable — never substitute chunk silently` |
| `passage_multi_witness_unavailable` | `multi-witness passage search unavailable` |
| `passage_option_unsupported` | `chunk option sent with passage method` |
| `passage_scope_unsupported` | `passage index has no Local-library records` |
| `witnesses_require_passage_method` / `witnesses_and_text_conflict` / `witnesses_required` / `too_many_witnesses` / `witness_too_long` / `sort_requires_multi_witness` | `witness input rejected: <message>` |
| `disabled` / `localhost_only` | `the API is switched off or local-only on this server` |
| `internal_error` | `server error — failed, not zero results` |
| other / unknown | `request failed: <code> — <message>` |

## Throttle

All scripts share `scripts/throttle.py` with independent token buckets:
`search`, `browse`, `parallels` (default 96 rpm, burst 5), `details` and
`criteria` (at most 24 rpm, burst 1). State
persists in `state/throttle.json` under a file lock. You do not call the
throttle directly — every endpoint script acquires its bucket internally.

Workload sizing: a typical scholarly query with 3 phrases + top-10 drill-down
is ~3 search calls + ~10 browse calls = ~13 requests. Comfortably under the
server's 120 rpm per bucket. A heavier query (5 phrases + top-25 + shelfmark
lookups for 3 known witnesses) is ~5 + 25 + 3 = ~33 requests
spread across two buckets — still safe with throttle pacing.

**Daily budgets.** The server also counts requests per address over a trailing
24 hours: one budget shared by search, browse and parallels (2,000 by default;
`limits.daily_requests_per_address` in `GET /api/capabilities`), and a separate
one for manuscript details (2,000; the plain `/manuscript` record page spends it
too; the plain page and whole-text pages spend the shared budget, one request per
text shown). Every request that reaches the check counts, including one refused as
invalid or busy. Over it, 429 `daily_limit_reached` with a `Retry-After` of up to
a day. The throttle cannot pace around a daily budget: on `daily_limit_reached`,
stop calling that endpoint group, report what was done and what was not, and give
the Retry-After. Never loop. Bulk access is a conversation with the maintainers.

## Letter-level composition matching

Use `parallels.py --method passage --text-file passage.txt` for letter-level
matching, including the request “גרסת האותיות”. Legacy word-chunk search remains
available with `--method chunk`. Never silently substitute it if passage is
unavailable. Read [references/api_contract.md](references/api_contract.md) for
options, multi-witness inputs, and response warnings.

- Search meaningful sections separately when common prayer or biblical quotations
  dominate. Record the input and label excerpts; an assembled excerpt is not a
  new continuous manuscript transcription.
- Several witnesses of one work can be supplied with `--witnesses-file`. Do not
  concatenate different witnesses into one input. Sides of a fragment may also be
  searched separately, then results deduplicated by locator.
- Inspect matches, not just scores. Distinguish another copy of the same work,
  partial verbal parallels, analogous rulings, and common quotations. A high
  score for standard prayer language does not identify a composition.
- Browse promising results before quoting. Distinguish the source itself and
  duplicate photographs from independent witnesses.
- Report `passage_results_truncated` and caps: failure to find a parallel does not
  establish its absence. Scores count matched letters, are not probabilities,
  and are not comparable with chunk scores.
- Do not fill a damaged legal conclusion from a parallel without evidence of a
  textual relationship. Mark restorations and inspect images. Catalog attribution
  and bibliography are leads, not proof that this particular text was published.
- State whether text is automatic, an existing scholarly transcription, or checked
  against photographs. For image-checked work retain API provenance in research
  notes and explain the additional checking.

## Scholarly editions

Where the server searches the scholarly editions (FGP and PGP transcriptions), a
text search (every mode but `title`, `shelfmark` and `catalog`) reads them as well
as the automatic transcriptions. `--sources all` (the server's default there),
`--sources editions` (editions only), `--sources editions_translations` (the
editions and the FGP and PGP translations), `--sources translations` (the
translations only) or `--sources automatic` (the automatic transcriptions only)
choose. `all` reads the
translations too, where the server holds them. Every choice but `automatic` is
refused with `title`, `shelfmark` and `catalog`.

- With editions, results are **one per page**. Each adds `sources` (what matched:
  `automatic`, `fgp_edition`, `pgp_edition`, `fgp_translation`,
  `pgp_translation`), `edition` (the best member's edition record, null when the
  automatic transcription leads; its `relation` is `edition` or `translation`, and
  `language` a translation's language), `members` (every
  matching text of the page, each with its own snippet and locator) and
  `page_identified` (false: an edition hit whose page could not be named;
  `locator.p_num` is then null).
- Read an edition with `browse.py --sys-id <locator.sys_id> --version
  <edition.version>` (`fgp:<id>` / `pgp:<id>`), both from the same result, adding
  `--uid` only when `page_identified` is true and the uid is a page's
  (`IE<N>_P<M>_FL<K>`; when false the uid is the edition's). The
  text is that edition's own, whole (`text_source` `fgp_edition` / `pgp_edition`);
  credit it with `edition.credit` verbatim. Without a page locator the page is the
  edition's own, or page 1 with the warning `page_not_identified`. Browse's
  `edition.page_identified` is the whole text's (true only when the index places
  all of it on one page): false for a text over several pages is not a
  contradiction of the search result's `page_identified`, which says where the
  match is. A result that folded others in (`also_in`) lists their `members`
  too; each member's own `locator` says where its match is.
- **A translation is not the manuscript's text.** A result whose `sources` are
  all translations matched only in a modern translation: the phrase is not shown
  to be in the manuscript. `stage.py` lists such matches apart
  (`_translation_matches`), never counts them as phrases, and gives a page found
  only that way tier T. Read a translation with `--version` like an edition
  (`text_source` `fgp_translation` / `pgp_translation`), never quote it as the
  witness's words, and credit its translator with `edition.credit` verbatim.
- Where the translations are not searched, `--sources editions_translations` is
  answered from the editions with the warning `translations_unavailable`, and
  `--sources translations` fails with `translations_unavailable`.
- Where the editions are not searched, `--sources all` is answered from the
  automatic transcriptions with the warning `editions_unavailable`, and
  `--sources editions` / `--version` fail with `editions_unavailable`. The
  warning `editions_skipped` means the editions could not be searched this time.

## Catalogue search

`--search-mode catalog` searches the **catalogue records' text**, not the
manuscripts': FJMS titles, descriptions and full entries, PGP descriptions and
library titles, in Hebrew and English with their automatic translations. Every
word must be in one record; quoted words are a phrase; a Hebrew word also matches
after the common prefixes. One result per manuscript, adding `catalogue_source`
(`fjms`, `pgp`, `libraries`), `catalogue_field`, `automatic_translation` and
`near_spelling`.

- **A catalogue hit says what a catalogue calls a manuscript, never what it reads.**
  Report it as a catalogue description, with its source; browse the page before
  saying the text contains anything.
- `--near-spellings` (catalog and title) adds plene/defective Hebrew spellings and
  Latin-letter words one or two letters different; `--no-translations` (catalog
  only) leaves the automatic translations out.
- Served only where `GET /api/capabilities` lists `catalog` in `search_modes`;
  elsewhere `catalog_unavailable`.

## Manuscript features (filters)

Script style and region, language, vocalization, columns, lines, physical status,
material, attributes, period of copy and measured sizes go in `filters.criteria`.
List the keys and values first, then copy them exactly:

```bash
python scripts/criteria.py --keys-only
python scripts/criteria.py --criterion style --criterion region
python scripts/search.py --query "ברוך" --criteria-json '{"style":{"values":["Square"]},"period":{"min":1000,"max":1200}}'
```

Lists take `{"values": [...], "mode": "only"|"except", "source": ...}`, ranges
`{"min", "max", "not_recorded", "source"}`; `source` (`either`, `catalogue`,
`measured`) only where the criterion lists `sources`. Entries combine with AND. A
value the list does not give is `unresolvable_filter_value`; a criterion this
server cannot answer is `filter_unavailable` (the request is never run without
it). `materials` / `date_from` / `date_to` beside `criteria.material` /
`criteria.period` is `invalid_combination`. If a feature cannot be filtered, say
so, then judge it from returned metadata and text.

## Examples

Run from the installed skill directory or use absolute script paths:

```bash
python scripts/stage.py --phrase "זכרינו לחיים" --phrase "המלך המשפט" --search-mode exact --limit 50
python scripts/parallels.py --method passage --text-file passage.txt
python scripts/parallels.py --method passage --witnesses-file witnesses.json --sort fused
python scripts/parallels.py --method chunk --text-file passage.txt --mode variants
python scripts/search.py --query "ENA 1628.38" --search-mode shelfmark --limit 5
python scripts/search.py --query "סעדיה גאון" --search-mode catalog --near-spellings
python scripts/search.py --query "זכרינו לחיים" --search-mode exact --sources editions
python scripts/browse.py --sys-id 990053090560205171 --p-num 2 --volume-ie IE149740278 --text-cap 10000
python scripts/browse.py --sys-id RETURNED_SYS_ID --version RETURNED_EDITION_VERSION
```

Search and parallels support library inclusion/exclusion via `--library CUL,JTS`
and `--library-mode include|exclude`, and manuscript features via `--filters-json`
(`criteria` key); search and stage also take `--criteria-json`.

## Catalog, bibliography and source credits

After resolving a manuscript ID, use `scripts/details.py` to fetch the relevant
source section. For example:

```bash
python scripts/details.py --sys-id RETURNED_SYS_ID --section fjms_bibliography
python scripts/details.py --sys-id RETURNED_SYS_ID --section nli_bibliography
python scripts/details.py --sys-id RETURNED_SYS_ID --section pgp_sources
# Continue using the actual response values:
python scripts/details.py --sys-id RETURNED_SYS_ID --section fjms_bibliography --offset NEXT_OFFSET --snapshot RETURNED_SNAPSHOT
```

The script requests one page only. Follow `next_offset` with the same snapshot;
null ends that section. Read [references/api_contract.md](references/api_contract.md)
for sections, availability states and error handling. The `details` throttle bucket
is separate, capped at 24 requests/minute with burst 1; respect server Retry-After.
Details have their own daily budget (see "Throttle"): fetch only the sections you need.

Preserve publication authors, titles, page references, catalog sources and
mention/edition/translation roles. Match credits to the document/page actually
used; browse's PGP transcription_source credits the selected text. Local empty or
uncached results do not establish absence, and references alone do not prove the
exact passage was published. Preserve these credits inside generated research files.

## Crediting sources in the report

Credit whoever made the text quoted: a PGP transcription with
`metadata.pgp.transcription_source`; an edition read with `--version` with
`edition.credit` verbatim; the automatic transcription (`text_source` `snippet`,
and search snippets) with this citation, unchanged:
Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., & Gila, Y. (2025). MiDRASH Automatic Transcriptions. Zenodo. https://doi.org/10.5281/zenodo.17734473
Credit Dicta Genizah Search (https://genizahsearch.com) with the retrieval date.
Never credit an AI translation or analysis to a scholar; if provenance is absent,
say so.
