# GenizahSearch Search API

> Contract `schema_version: 1` · Last updated: 2026-12-31

A public, read-only HTTP API over the GenizahSearch corpus of Cairo Genizah manuscripts. It
searches the transcriptions (exact words, letter-confusion variants, near spellings, Responsa
Project syntax), the titles, the shelfmarks and the catalogue records; returns one manuscript page
with its transcription, metadata and image; finds manuscripts that share passages with a text you
send; and describes its own features and filter values.

- **Base URL:** `https://genizahsearch.com/api`
- **Format:** JSON requests and responses, UTF-8.
- **Access:** anonymous, with no API key, limited per client IP address (see
  [Rate limits and budgets](#rate-limits-and-budgets)).
- **Clients:** the [`cairo-genizah-research` skill](../skills/cairo-genizah-research/SKILL.md) is a
  complete client of this API (search, then browse, then rank). AI assistants can connect to the
  [MCP server](#mcp-server) instead.

## Stability

This is a public research-automation API. We aim to keep this contract stable. Breaking changes
(request shape, response envelope shape, error codes) ship only with major website releases and are
announced in `CHANGELOG.md` and in the [Changelog](#changelog) below. Additive changes (new optional
fields, new optional request keys, new endpoints) may ship at any time. A change to which results a
mode returns, within the same request and response shape, may also ship at any time when it makes a
mode do what this document says or match the website's search of the same name; such changes are
dated in the Changelog.

The contract is versioned by `schema_version` alone (currently `1`). `GET /api/capabilities`
reports the website release a deployment runs as `api_version`; that is not an API version.

**Interactive docs:** [`/api/docs`](https://genizahsearch.com/api/docs) (Swagger UI),
[`/api/redoc`](https://genizahsearch.com/api/redoc) (ReDoc) and
[`/api/openapi.json`](https://genizahsearch.com/api/openapi.json) (OpenAPI). The addresses agents
guess redirect (307) to them: `/docs`, `/swagger`, `/api-docs` and `/api/` to `/api/docs`;
`/redoc` to `/api/redoc`; `/openapi.json`, `/swagger.json`, `/api/swagger.json` and
`/api/v1/openapi.json` to `/api/openapi.json`; `/SEARCH_API.md`, `/api/SEARCH_API.md` and
`/docs/SEARCH_API.md` to this reference.

---

## Overview

| Method | Path | Purpose |
| ------ | ---- | ------- |
| `POST` | `/api/search` | Search the corpus: text, titles, shelfmarks or catalogue records |
| `GET` | `/api/browse` | One manuscript page: its text, PGP / FJMS / NLI metadata and image |
| `POST` | `/api/parallels` | The manuscripts that share passages with a text you send |
| `GET` | `/api/capabilities` | Which optional features, limits and timeouts this deployment has |
| `GET` | `/api/criteria` | The manuscript features `filters.criteria` accepts, with counts |
| `POST` | `/api/search/jobs`, `/api/parallels/jobs` | The same searches as background jobs ([Background jobs](#background-jobs)) |
| `GET` | `/api/chatgpt/manuscript-details` | Catalogue, bibliography and source-credit records ([Manuscript details](#manuscript-details)) |
| `POST` | `/mcp` | The MCP server ([MCP server](#mcp-server)) |

The usual flow is: search, take a result's `uid` and `locator.sys_id`, and read that page with
`/api/browse` (see [Drill-down locator round-trip](#drill-down-locator-round-trip)).

**The responses are not uniform**, so do not write one envelope parser for all of them. A
successful response from the five core endpoints (`/api/search`, `/api/browse`,
`/api/parallels`, `/api/capabilities`, `/api/criteria`) is JSON and carries `schema_version`.
The background-job control responses (submit, status, cancel), the manuscript details and the
MCP server have their own shapes without it; a job's result is the core endpoint's own body.
Beyond that:

- `/api/search` and `/api/parallels` carry `source`, `generated_at`, `count`, `total`,
  `warnings[]`, `results[]` and `request`.
- `/api/browse` carries `source`, `generated_at` and `warnings[]`, and returns the page as top-level
  fields: it has no `results[]`, no `count` / `total` and no `request`.
- `/api/capabilities` and `/api/criteria` are fixed-shape descriptors, with no `source` and no
  `generated_at`.

A failure returns `{"error": {"code": "...", "message": "..."}}` with a 4xx or 5xx status; see
[Error envelope](#error-envelope) for the cases that return something else.

Two things to know before you write a client:

- **`request` reports the effective request, not what you sent.** On `/api/search` and
  `/api/parallels` it is the last key of the response and gives the values after defaults and
  caps (`limit_effective`, `responsa_options_effective`, the passage policy that ran). Use it to
  reproduce a result. `/api/browse` has no `request`; its `locator` is the resolved address of the
  page, which you can send again.
- **A 5xx from the public deployment may not be JSON.** A request that outlives the edge proxy in
  front of the server gets the proxy's own plain-text error. Branch on the HTTP status first and
  parse the body only if it parses as JSON (see
  [Timeouts and the edge proxy](#timeouts-and-the-edge-proxy)).

The synchronous endpoints do not depend on cookies or a session: no cookie or session state
changes what a request returns. Earlier requests count only against the per-address limits: past
the per-minute limit or the daily budget, an otherwise identical request gets 429 (see
[Rate limits and budgets](#rate-limits-and-budgets)). Background jobs keep state: a job moves
from `queued` to `running` to a finished state, its result expires, and only the client address
that submitted it can read it (see [Background jobs](#background-jobs)).

---

## Quick Start

### Search for manuscripts

```bash
curl -s -X POST https://genizahsearch.com/api/search \
  -H "Content-Type: application/json" \
  -d '{"query": "אחד מי יודע", "search_mode": "variants", "limit": 5}' \
  | python -m json.tool
```

Response shape (truncated):

```json
{
  "schema_version": 1,
  "source": "search",
  "query": "אחד מי יודע",
  "mode": "variants",
  "count": 5,
  "total": 42,
  "warnings": [],
  "generated_at": "2026-09-08T14:25:36Z",
  "results": [
    {
      "uid": "IE167876818_P000001_FL167876820",
      "locator": {"sys_id": "990052326940205171", "volume_ie": "IE167876818", "p_num": "1"},
      "is_synthetic": false,
      "score": 32.2649,
      "shelfmark": "T-S AS 194.244",
      "title": "",
      "library": {"code": "CUL", "name": "Cambridge University Library"},
      "snippet": "...",
      "match_terms": ["..."],
      "image_url": "..."
    }
  ],
  "request": {"search_mode": "variants", "limit": 5, "limit_effective": 5, "filters": null, "offset": 0},
  "next_cursor": "eyJ2IjoxLCJrIjoi..."
}
```

Results arrive in the server's order (there is no `rank` field), and `score` does not always follow
it: see [Order and `score`](#order-and-score). `count` is how many results this response carries;
`total` is how many matched. When more matched than this page holds, send the same request again
with `"cursor": next_cursor` for the next page (see [Paging](#paging)). Take a result's `uid` and
`locator.sys_id` to read the page with `/api/browse`.

For a manuscript's catalogue records, bibliography and edition credits, see
[Manuscript details](#manuscript-details).

### Drill down to a manuscript page

```bash
curl -s "https://genizahsearch.com/api/browse?sys_id=990052326940205171&uid=IE167876818_P000001_FL167876820" \
  | python -m json.tool
```

Response shape (truncated):

```json
{
  "schema_version": 1,
  "source": "browse",
  "generated_at": "2026-09-08T14:26:51Z",
  "locator": {
    "uid": "IE167876818_P000001_FL167876820",
    "sys_id": "990052326940205171",
    "volume_ie": "IE167876818",
    "p_num": 1,
    "fl_id": "167876820"
  },
  "page_indexing": "1-based",
  "is_synthetic": false,
  "shelfmark": "T-S AS 194.244",
  "title": "",
  "library": {"code": "CUL", "name": "Cambridge University Library"},
  "text": "...",
  "text_source": "snippet",
  "text_truncated": false,
  "metadata": {},
  "image": {},
  "warnings": []
}
```

The fields are flat: `shelfmark`, `text` and `text_source` sit at the top level, the library is
`library: {code, name}`, the image is under `image` and the page's address is `locator`. There is
no `manuscript` or `page` object and no `request` key.

### Find composition parallels

```bash
curl -s -X POST https://genizahsearch.com/api/parallels \
  -H "Content-Type: application/json" \
  -d '{"text": "ואם בכי אבכה ומה ילד לי יגון", "chunk_size": 4, "mode": "variants"}' \
  | python -m json.tool
```

Response shape (truncated):

```json
{
  "schema_version": 1,
  "source": "parallels",
  "source_text": "...",
  "chunk_size": 4,
  "mode": "variants",
  "count": 108,
  "total": 108,
  "warnings": [],
  "generated_at": "2026-09-08T14:26:12Z",
  "results": [
    {
      "uid": "IE167876818_P000001_FL167876820",
      "locator": {"sys_id": "990052326940205171", "volume_ie": "IE167876818", "p_num": "1"},
      "is_synthetic": false,
      "score": 55.0,
      "shelfmark": "T-S AS 194.244",
      "library": {"code": "CUL", "name": "Cambridge University Library"},
      "snippet": "...",
      "matches": []
    }
  ],
  "request": {"mode": "variants", "chunk_size": 4, "method": "chunk", "limit_effective": 183}
}
```

`results[]` holds one group per manuscript that shares sequential chunks of words with the text.
Each item has the fields of a `/api/search` result plus `matches[]`; the manuscript's `sys_id` is
inside `locator`. Three numbers are easy to misread:

- **`count` and `total` are always equal on `/api/parallels`.** Do not read `total > count` as
  "there is more" here (it means that only on `/api/search`).
- **`request.limit_effective` counts rows, not groups**, so it is normally larger than `count`:
  above, 183 matching rows collapsed into 108 manuscript groups. It is not a page size.
- **`results[]` is truncated in this example.** A real response carries `count` items.

### Error responses

The five core endpoints and the background-job routes return their errors in one envelope. A
wrong HTTP method and an edge-proxy timeout are the exceptions ([Error envelope](#error-envelope)),
and the MCP server answers with JSON-RPC errors ([MCP server](#mcp-server)).

```json
{
  "error": {
    "code": "rate_limited",
    "message": "Too many requests"
  }
}
```

See [Error codes](#error-codes) for the full list.

---

## Attribution & Citation

If you use GenizahSearch or its API in academic research, please cite the underlying data sources:

- **MiDRASH Transcriptions (primary text corpus):** Stoekl Ben Ezra, D., et al. (2025). *MiDRASH Automatic Transcriptions of the Cairo Geniza Fragments* [Data set]. Zenodo. [doi.org/10.5281/zenodo.17734473](https://doi.org/10.5281/zenodo.17734473)
- **Princeton Geniza Project (PGP):** Curated transcriptions, translations, and metadata — [geniza.princeton.edu](https://geniza.princeton.edu/)
- **Friedberg Jewish Manuscript Studies (FJMS / FGP):** Domain classifications, scholarly joins, bibliography, and catalog records — [fjms.genizah.org](https://fjms.genizah.org/)
- **National Library of Israel (NLI):** Manuscript images served via IIIF manifests

For full credits including hosting and development attribution, see the [Credits & Data section in the main README](../README.md#credits--data).

---

## Endpoint: POST /api/search

Searches the corpus. The body is a JSON object; an unknown top-level field is 400
`invalid_request` (the message for a top-level `mode` says to use `search_mode`).

### Request — non-Responsa example

```json
{
  "query": "rambam",
  "search_mode": "exact",
  "gap": 0,
  "limit": 50,
  "filters": {
    "library": ["CUL", "JTS"],
    "domains": ["Responsa and Halakhic Decisions"],
    "date_from": 1100,
    "date_to": 1300
  }
}
```

### Request — Responsa example

```json
{
  "query": "תשובה",
  "search_mode": "responsa",
  "responsa_options": {
    "variants": true,
    "ja": true,
    "flex_spacing": false,
    "bidirectional": false
  },
  "gap": 5,
  "limit": 25
}
```

### Request fields

| Name | Type | Constraint | Default | Notes |
| ---- | ---- | ---------- | ------- | ----- |
| `query` | string | 1–1,000 characters after trimming | required | Empty after trimming → 400 `query_required`; longer → 400 `query_too_long`. The cap applies to the string as sent, not to its expansions. |
| `search_mode` | enum | `exact \| variants \| variants_extended \| responsa \| title \| shelfmark \| fuzzy \| catalog` | required | What is searched and how: see [Search modes](#search-modes). `shelfmark` is a broad lookup, not an exact one: see "Shelfmark search: what it matches"; `GET /manuscript?shelfmark=` is the exact lookup. Any other value (for example `regex`) → 400 `invalid_request`. |
| `responsa_options` | object \| null | `search_mode="responsa"` only | `null` | See [`responsa_options` sub-fields](#responsa_options-sub-fields). |
| `gap` | integer | `>= 0`; `0` with `title`, `shelfmark` and `catalog`; at most `10` except with `responsa` | `0` | Words allowed between the query's words. A larger value is refused, never clamped. `responsa` takes any gap up to 4,294,967,294. |
| `limit` | integer | `1..100` (`fuzzy`: `1..SEARCH_API_FUZZY_MAX_LIMIT`, default 500) | `50` | Results to return. Over the mode's maximum → 400 `limit_too_high`; over 2,000 → 400 `invalid_request`. A `fuzzy` search sent without `limit` returns up to 250 (or `SEARCH_API_FUZZY_MAX_LIMIT`, if lower). |
| `filters` | object \| null | see [Filters](#filters) | `null` | Restrict the search to some manuscripts. |
| `near_spellings` | bool \| null | `catalog` and `title` only | `false` | Also find near spellings: a Hebrew word in its plene or defective spelling (one vav or yod added or dropped, as Responsa's `%word`), and a word in Latin letters with one letter different from five letters, two from nine (Saadia finds Saadya). With `catalog`: only spellings the catalogue holds; manuscripts found only through one come after the rest, with `near_spelling: true`. With `title`: each word of the query is found on its own, anywhere in the title and in any order, as typed or as a near spelling (a Latin-letter one only where some title holds it as a word); without it the query is found as one phrase. A word with a quote mark (an abbreviation such as `רמב"ם`) is found with its mark either way. |
| `include_translations` | bool \| null | `catalog` only | `true` | `false` leaves the catalogue's automatic translations out. |
| `sources` | enum \| null | `all \| editions \| editions_translations \| translations \| automatic`; not with `title`, `shelfmark` or `catalog` | `null` (`all` where the server searches the editions) | Which texts are searched: see [Scholarly editions and translations](#scholarly-editions-and-translations-sources). |
| `cursor` | string \| null | a `next_cursor` this server gave, unchanged | `null` | The next page of the same search: send the same body with it (only `limit` may change). See [Paging](#paging). |

### Search modes

| `search_mode` | What it matches | Ceiling and budget |
| ------------- | --------------- | ------------------ |
| `exact` | The words as typed, as whole words, with no spelling variation: the website's Exact. A word inside a longer one (a prefixed form, for example) is not matched; for prefixed forms use `responsa` with `#word`. A phrase that crosses a page break is found. | 30 s, interactive |
| `variants` | Letter-confusion spellings at the website's default (Basic) settings: the 30 most frequent confusion pairs plus the website's custom letter pairs, one change per word. | 60 s, heavy |
| `variants_extended` | The website's Extended level at its defaults: 70 pairs, up to two changes per word. **Background jobs only** (`POST /api/search/jobs`): a synchronous request is 400 `background_job_required`. | the background-job time limit |
| `fuzzy` | Near spellings: every whole word within one edit of the query word, two edits from 5 letters (an edit is a letter added, dropped or changed, or two neighbours swapped), prefixed forms included. A word of one or two letters has no near spellings: it takes the letter-confusion spellings of the website's Maximum level instead (the 150 most frequent pairs plus the website's custom letter pairs). The slowest mode. | 110 s, heavy |
| `responsa` | Responsa Project syntax in `query` (see [Responsa query string syntax](#responsa-query-string-syntax)), with `responsa_options`: the website's Advanced mode (formerly Responsa). | 30 s, interactive |
| `title` | The words in the manuscripts' titles (FJMS title metadata): as one phrase, or word by word with `near_spellings`. Results come in shelfmark order. | 30 s, interactive |
| `shelfmark` | A broad shelfmark lookup, in shelfmark order: see [Shelfmark search: what it matches](#shelfmark-search-what-it-matches). | 30 s, interactive |
| `catalog` | The catalogue records' text, not the manuscripts': see [Catalogue text search](#catalogue-text-search). Only where `/api/capabilities` lists it in `search_modes`; elsewhere 400 `catalog_unavailable`. | 30 s, interactive |

The website's Maximum variant level is not offered. "Heavy" and "interactive" name the two
concurrency budgets (see [Rate limits and budgets](#rate-limits-and-budgets)); the ceilings are the
defaults of the variables in [Configuration](#configuration-environment-variables).

### Filters

`filters` restricts a search to some manuscripts. Every sub-field is optional, and the filters
combine with AND. An unknown key is 400 `invalid_request`; an unknown value is 400
`unresolvable_filter_value`. `/api/parallels` takes the same object.

| Key | Type | Meaning |
| --- | ---- | ------- |
| `library` | list of library codes | e.g. `["CUL", "JTS", "Oxford"]`. Applied before the result cap, with the other filters. |
| `library_filter_mode` | `include \| exclude` | `include` (the default when omitted): only manuscripts in the listed libraries. `exclude`: only manuscripts in none of them. |
| `domains`, `authors`, `works` | lists of strings | FJMS domain labels (e.g. `Piyyut`, `Letters`), author names and work titles. |
| `criteria` | object | The manuscript features: script style and region, language, vocalization, columns, lines, physical status, material, attributes, period of copy and measured sizes. See [Manuscript features](#manuscript-features-filterscriteria) and `GET /api/criteria`. |
| `materials` | list of strings | Writing material as the catalogue records it (`Paper`, `Vellum`, `Papyrus`, ...); any one matches. Read as `criteria.material` with source `catalogue`. |
| `date_from`, `date_to` | integers (years CE) | The period of copy: a manuscript matches when a catalogue record's copy-date span overlaps the range. Read as `criteria.period`. |

`materials`, `date_from` or `date_to` sent together with the criterion it is read as
(`criteria.material`, `criteria.period`), even an empty one, is 400 `invalid_combination`. Filters
that are valid but cannot be applied right now are 503 `filter_unavailable`; a request is never run
without a filter it asked for.

### `responsa_options` sub-fields

| Name | Type | Default | Notes |
| ---- | ---- | ------- | ----- |
| `variants` | bool | `false` | morphological and orthographic variants |
| `ja` | bool | `false` | Judeo-Arabic transliteration variants |
| `flex_spacing` | bool | `false` | tolerate variable spacing within a phrase |
| `bidirectional` | bool | `false` | match the phrase in either word order |

The names follow the desktop application's checkboxes. Any other field (`variant_mode`, higher
variant levels) is 400 `invalid_request`. Omitting `responsa_options` in `responsa` mode is the
same as sending all four as `false`.

### Responsa query string syntax

With `search_mode="responsa"`, the `query` string itself takes a Responsa Project style syntax. In
every other mode these characters are matched literally. Words are separated by spaces, and
modifiers stack.

| Syntax | Example | Meaning |
| ------ | ------- | ------- |
| plain word | `שלום` | the word as a whole word, the first and last words of a query included (`כהנים גדול` does not match `כהנים גדולים`); a bracket inside the word in the text is passed over (`שלום` matches `של[ו]ם`) |
| star at the end | `שלום*` | a whole word that begins with the letters, then any letters, none included (`שלום`, `שלומות`); a final letter before a `*` also takes its medial form |
| star inside | `כ*נים`, `כ*ה*נים*` | any letters inside the word, none included, as many `*` as typed (`כהנים`, `כוהנים`, `כנים`); never a space, digit, `_` or punctuation |
| star at the start | `*נים`, `*כ*ה*נים` | a whole word that ends with the letters, any letters before them, none included (`כהנים`, `בנים`, `נים`) |
| stars at both ends | `*כהנ*` | every whole word that holds the letters (`כהנים`, `ואלכהנות`) |
| grammatical prefixes | `#שלום` | the word and its Hebrew grammatical prefix forms (`ה`, `ב`, `ל`, `מ`, `ש`, `ו`, `כ`, and two-letter combinations such as `וה`, `שב`) |
| grammatical suffixes | `שלום#` | the word and its Hebrew grammatical suffix forms |
| prefixes and suffixes | `#שלום#` | every combination of the two above (600 forms) |
| plene/defective | `%שלום` | plene and defective spellings of the word |
| stacked modifiers | `%#שלום#` | plene/defective, prefixes and suffixes (`%` and a leading `#` in any order) |
| OR group | `(עץ/אילן)` | any of the alternatives at that position |
| modifier + OR | `#(שלום/שלומות)` | the prefixes applied to each alternative |
| negation | `-word` | leave out results whose matched page holds these letters anywhere inside a word (the page only, not the rest of the manuscript); `-` combines with `%` and `#` |
| per-pair gap | `word1 [3] word2` | up to 3 words between this pair (instead of the top-level `gap`) |
| line constraint | `\|word` / `word\|` | the word at the start / end of a manuscript line |
| line gap | `word1 [\|2] word2` | up to 2 line breaks between the pair |

Notes:

- The leading `#`, `%` and `-` and the trailing `#` apply to plain words, OR groups and patterns;
  the leading ones may come in any order.
- `[N]` and `[|N]` are gap markers, not search words: they do not count toward the gap and do not
  appear in `responsa_options_effective`.
- Wildcard expansion can be expensive. The Responsa cascade counts the real terms the lookup holds
  (at most 5,000) and may step down noisy options, saying so with a `query_downgraded` warning. A
  query still over the limit after every step down, one with too many words to search in good time
  (about 55 in a row, 18 under `AND`), or one with a word longer than 120 characters, is 400
  `responsa_query_too_large`.
- A `*` stands for any letters inside one word. Spelling variants and Judeo-Arabic apply to the
  letters around it; `%` expands every run of letters between stars, `#` the first or last run. A
  word with only one or two letters besides its `*` carries a `query_downgraded` note that its list
  may be cut (and `results_cut_off` when it is).
- Two star shapes are refused with 400 `responsa_unsupported_star`, never answered with an empty
  list: a word made only of `*` (it would match every word; use a gap such as `[1]`) and a `*` word
  whose letters hold punctuation. Every other position and number of `*` is searched.
- A match that crosses a page break is found for a sequence of up to 30 words on each side of the
  break (in Exact, Variants and Fuzzy too, for several words with no position constraint); only
  pages that follow each other in a manuscript are joined. A longer sequence of plain words is
  matched against the whole manuscript's text. (On a server with an older index, a query with `*`
  is matched across page breaks only when at most 2,000 manuscripts hold its words.) When some
  manuscripts could not be searched this way, `warnings[]` holds `results_cut_off` and a
  `query_downgraded:` note saying which. `AND`, line and position queries with `*` read whole
  manuscripts on the same terms.
- Responsa reads up to 150,000 candidate pages (other modes 50,000), and up to 50,000
  whole-manuscript texts or page-break joins of its own. A query whose every word holds a `*` is
  ordered by the number of matches on each page, then by shelfmark.

### Shelfmark search: what it matches

`search_mode="shelfmark"` is a broad lookup, not an exact one. It returns every manuscript
whose shelfmark:

- is the query, read loosely: case, spaces, dashes and dots aside (`ts12.123` and `T-S 12 123`
  find `T-S 12.123`);
- begins with it (`T-S 12.12` finds `T-S 12.120` to `T-S 12.129`); or
- holds the query's parts in the same order with other parts between them, where each part
  may be the start of a longer one. Only a plain number before the last part must be a whole
  number of the shelfmark, though it may still begin a part with letters. `T-S 12.12` also
  finds `T-S Ar.12.12` and `T-S AS 12.12`; `T-S A 12.12` finds `T-S AS 12.123`; `T-S 1.12`
  finds `T-S 10H3.12`, but not `T-S 12.12`.

The rules are applied to the catalogue's shelfmark and also to the one the server's cache of NLI
catalogue records holds for a manuscript, where the two differ; a result matched through NLI's
shows the catalogue's shelfmark, which need not fit the rules. The cache holds the records the
server has fetched, so such matches can differ between servers and over time.

When none of these finds anything, two more readings are tried, and what they find need not fit
the rules above: a Cambridge Digital Library classmark (`MS-MOSSERI-III-00027-O` finds
Mosseri's `Ms. III 27O`), and a shelfmark written as a library's catalogue writes it
(`Cambridge University Library, Ms. T-S K 08.026` finds `T-S K8.26`). A search that still finds
nothing is tried once more with another spelling (the next section).

So `{"query": "T-S NS J22", "search_mode": "shelfmark"}` returns 11 manuscripts: T-S NS J22
and T-S NS J220 to T-S NS J229 (measured on the catalogue, 2026-11-29). The results come in
shelfmark order, which is not a ranking: the shelfmark asked for comes before its longer
neighbours, but compare each result's `shelfmark` with the one you want before you take it
as that manuscript. For one manuscript by its shelfmark, use
`GET /manuscript?shelfmark=<shelfmark>`: the exact lookup. It opens the record when one
manuscript has that shelfmark and lists them when several do; a similar shelfmark is only
listed, under "No manuscript has exactly this shelfmark", never opened.
A shelfmark in the record's own path, `/manuscript/<shelfmark>` (or
`/manuscripts/<shelfmark>`), redirects (307) to this lookup.

### Shelfmark search: another spelling

A `search_mode="shelfmark"` search that finds nothing is searched once more, inside the same
request, when the shelfmark resolver answers another spelling of it exactly:

- a loosely written Lewis-Gibson shelfmark, rewritten as the catalogue writes it: `L-G Bible
  6.26`, `L-G Bib. 6.26`, `Lewis-Gibson Bible 6.26` and Cambridge's `MS-LG-BIBLE-00006-00026`
  are searched as `L-G Bib. VI 26`. Only a complete shelfmark (collection, series, volume,
  number) is rewritten, and only to a volume the series has;
- a Bodleian shelfmark cited as the literature cites it: `Bodl. MS Heb. e. 25, fol. 5`,
  `MS Heb. e. 25 f. 5` and `Oxford, Bodleian Library, MS Heb. e. 25/5` are searched as
  `MS heb. e.25/5`. The library's name in front (`Bodl.`, `Bodleian`, `Bodleian Library`,
  `Oxford`) is dropped and `fol. N`, `fols. N` or `f. N` is read as the leaf `/N`; a leaf is
  read only as digits, so `fol. 5a` and `fols. 5-6` are not rewritten;
- a shelfmark with a library's name or short name in front: `CUL L-G Bib. VI 26` is searched
  as `L-G Bib. VI 26`. The name still chooses the library: where two libraries hold the same
  shelfmark, the named library's record is returned (as Browse opens it).

The second search keeps every filter and setting of the first and runs under the same deadline,
among the manuscripts the resolver names for that spelling only (the shelfmark search reads a
spelling more widely than the resolver: `A 1`, left when `Manchester` is taken off, matches tens of
thousands of shelfmarks). The request counts once against the rate limit and the daily budget.
When it finds something, its results are returned with `query` and `request.search_mode` as sent,
and `warnings[]` holds `{"code": "shelfmark_searched_as", "searched_as": "...", "message": "..."}`
naming the spelling searched. When it finds nothing too, the answer is the empty one, with no
warning. A spelling the catalogue already holds is never rewritten, so `L-G Bib. V 26` is searched
as written.

### Catalogue text search

`search_mode="catalog"` searches what the catalogues say about the manuscripts, not their text: the
FJMS catalogue's titles, descriptions and full entries, PGP's descriptions and the library titles,
in Hebrew and English, with their automatic translations (leave those out with
`include_translations: false`).

- Every word must be in one record. A Hebrew word also matches after the common prefixes
  (ה ו ב ל מ ש כ and their pairs); quoted words are a phrase. `near_spellings` adds near spellings
  the catalogue holds.
- One result per manuscript, ranked titles first and original text before translation. Each
  result adds `catalogue_source`, `catalogue_field`, `automatic_translation` and `near_spelling`
  (see [Response item fields](#response-item-fields)). `total` is the exact number of matching
  manuscripts.
- A catalogue hit says what a catalogue calls a manuscript, never what the manuscript reads.

### Scholarly editions and translations (`sources`)

Where the server searches the scholarly editions (the FGP and PGP transcriptions), the text modes
can read them beside the automatic transcriptions and, where the server's editions index holds
them, the FGP and PGP translations (mostly English and modern Hebrew). `sources` chooses:

| `sources` | Texts searched |
| --------- | -------------- |
| `all` (the default where the editions are searched) | the automatic transcriptions, the editions and, where held, the translations |
| `editions` | the editions only |
| `editions_translations` | the editions and the translations |
| `translations` | the translations only |
| `automatic` | the automatic transcriptions only; the response is exactly as on a server without editions |

- When the editions are read, results are **one per page**. Each item adds `sources`,
  `page_identified`, `edition` and `members`, and sometimes `also_in` (see
  [Response item fields](#response-item-fields)). The item's own `snippet`, `excerpt` and `score`
  are its first member's.
- A translation never supplies the snippet of a result that also matched in a transcription, and
  leads a result only when nothing else on its page matched. English words are found in any case.
- Where the editions are not searched, `all` is answered from the automatic transcriptions with the
  warning `editions_unavailable`, and `editions`, `editions_translations` and `translations` are
  400 `editions_unavailable`.
- Where the editions are searched but the translations are not, `editions_translations` is answered
  from the editions with the warning `translations_unavailable`, and `translations` is 400
  `translations_unavailable`.
- When the editions cannot be searched for one request (their worker failed or was busy), the
  results are the automatic transcriptions' alone, with the warning `editions_skipped`.
- Read an edition or a translation whole with `GET /api/browse?sys_id=...&version=<edition.version>`.

### Cross-field validation rejections

| Input | Error code | HTTP |
| ----- | ---------- | ---- |
| `responsa_options` set and `search_mode` is not `responsa` | `invalid_combination` | 400 |
| `gap` other than `0` with `title`, `shelfmark` or `catalog` | `invalid_combination` | 400 |
| `gap` over `10` with any mode but `responsa` (Responsa `[N]` gaps have no such limit) | `invalid_combination` | 400 |
| `gap` over 4,294,967,294 | `invalid_request` | 400 |
| `near_spellings` set with a mode other than `catalog` or `title`; `include_translations` set with a mode other than `catalog` | `invalid_combination` | 400 |
| `sources` other than `automatic` with `title`, `shelfmark` or `catalog` | `invalid_combination` | 400 |
| `materials`, `date_from` or `date_to` together with `criteria.material` / `criteria.period` | `invalid_combination` | 400 |
| a top-level `mode` key | `invalid_request` | 400 (message: "unknown field 'mode' — use search_mode instead") |
| a `search_mode` that is not in the list, such as `regex` | `invalid_request` | 400 |
| `variants_extended` sent to the synchronous endpoint | `background_job_required` | 400 |
| `responsa` with a word made only of `*`, or a `*` word holding punctuation | `responsa_unsupported_star` | 400 |
| `responsa` whose words expand to more than 5,000 terms after every step down, too many words to search in good time, or a word longer than 120 characters | `responsa_query_too_large` | 400 |

A background job (`POST /api/search/jobs`) refuses the same bodies with the same codes.

### Response example

```json
{
  "schema_version": 1,
  "source": "search",
  "generated_at": "2026-11-30T12:34:56Z",
  "count": 1,
  "total": 1,
  "warnings": [],
  "results": [
    {
      "uid": "IE166947730_P000001_FL166947733",
      "locator": {
        "sys_id": "990051245800205171",
        "volume_ie": "IE166947730",
        "p_num": "1"
      },
      "score": 12.47,
      "shelfmark": "T-S 13J13.3",
      "title": "...",
      "snippet": "...",
      "excerpt": "...",
      "library": {"code": "CUL", "name": "Cambridge University Library"},
      "domains": ["Letters", "Ancillaries to the Main Work"],
      "dating": null,
      "image_url": "/api/nli_image_by_sysid/990051245800205171?page=0"
    }
  ],
  "request": {
    "search_mode": "responsa",
    "responsa_options": {"variants": true, "ja": true, "flex_spacing": false, "bidirectional": false},
    "responsa_options_effective": {"variants": true, "ja": true, "flex_spacing": false, "bidirectional": false},
    "gap": 5,
    "limit": 25,
    "limit_effective": 25,
    "filters": null,
    "offset": 0
  },
  "next_cursor": null
}
```

### Response fields

| Name | Type | Notes |
| ---- | ---- | ----- |
| `schema_version` | integer | `1` |
| `source` | string | `"search"` |
| `query` | string | the query as searched, trimmed (unchanged when a shelfmark search used another spelling) |
| `mode` | string | the engine's name for the mode: `exact`, `variants`, `variants_extended`, `fuzzy`, `Responsa`, `Title`, `Shelfmark` or `Catalog`. `request.search_mode` repeats what you sent. |
| `gap` | integer \| null | the gap, or `null` when it was `0` |
| `filters` | object \| null | the filters applied |
| `count` | integer | results in this response |
| `total` | integer | how many matched, the same on every page of a search. When the engine reached its candidate limit, `total` counts the matches among the candidates it read, and `warnings[]` holds `results_cut_off`. |
| `warnings` | array | see [Warnings array](#warnings-array) |
| `generated_at` | string | ISO-8601 UTC |
| `results` | array | the results, in the server's order (see [Order and `score`](#order-and-score)) |
| `request` | object | the effective request (see [Request echo](#request-echo)) |
| `next_cursor` | string \| null | send it as `cursor`, with the same request, for the results after these; `null` when there are none, when the next would lie past the deepest position a cursor reaches, or when this result cannot be paged (see [Paging](#paging)) |

### Response item fields

| Name | Type | Notes |
| ---- | ---- | ----- |
| `uid` | string \| null | the page, `IE{N}_P{M}_FL{K}`; send it unchanged to `/api/browse?uid=`. Not when `page_identified` is `false`: `uid` is then the edition's own identifier, read with `version` (below), and sent as `uid=` it can be refused. A match found in a manuscript's (or a codicological part's) text read whole, across a page break for example, is the page the match starts on, in `uid` and `locator` alike. `uid` is `null`, with the manuscript's first page in `locator`, only where that page cannot be told. |
| `locator` | object | always present; exactly `{sys_id, volume_ie, p_num}`, any of which may be `null`. `p_num` is a **string** (`"1"`). There is no `fl_id` here: only `/api/browse`'s locator has one, and reading `result["locator"]["fl_id"]` raises a `KeyError`. |
| `is_synthetic` | bool | `true` when the manuscript has no NLI catalogue record: an entry made for an inventory item known only from FJMS or from Cambridge. It has FJMS catalogue data but no NLI metadata; consider marking it so. |
| `score` | float | the result's relevance score in the index it was found in (BM25; for `fuzzy` a fixed weight by how far the spelling is from the query, so many are equal). It is not the order of the results everywhere: see [Order and `score`](#order-and-score). `0` for `title`, `shelfmark` and `catalog`, which are not scored. |
| `shelfmark` | string | the shelfmark for display |
| `title` | string | the manuscript's title (often Hebrew); may be empty |
| `snippet` | string | the text around the match, highlight markers removed |
| `match_terms` | list of strings | the matched words as the snippet highlighted them, in order of first appearance |
| `excerpt` | string | up to 500 characters of the page's text, from its beginning; for an edition or translation hit, that text's part on the hit's page (its unplaced parts when `page_identified` is `false`); may be empty |
| `library` | object | `{code, name}`, e.g. `{"code": "CUL", "name": "Cambridge University Library"}`. Not a bare string, and not under a `metadata` object (search and parallels items have no `metadata`). |
| `domains` | list of strings | FJMS domains; may be empty |
| `dating` | string \| null | the FJMS catalogue's copy date |
| `image_url` | string \| null | a server-relative path on the API host, such as `/api/nli_image_by_sysid/{sys_id}?page={n}` (`n` counts from 0), that proxies the library's image service; resolve it against the API host. It is not checked for availability. `null` where no image route is known to answer: Oxford, Mosseri, Lehmann and Geneva manuscripts, and a volume the server cannot tell apart. |
| `catalogue_source` | string | `catalog` only: where the matched record comes from: `fjms` (the FJMS catalogue), `pgp` (a PGP description) or `libraries` (the library catalogue title) |
| `catalogue_field` | string | `catalog` only: the record's field, e.g. `FreeDesc`, `RunningTitle`, `FullText`, `GenizahTitle` (FJMS), `description` (PGP), `title` / `title_en` (library) |
| `automatic_translation` | bool | `catalog` only: `true` when the matched record is an automatic translation |
| `near_spelling` | bool | `catalog` only: `true` when the manuscript was found only through a near spelling |
| `sources` | list of strings | only when the editions were read (`request.sources_effective` is not `automatic`): what matched on this page, from `automatic`, `fgp_edition`, `pgp_edition`, `fgp_translation` and `pgp_translation`, in rank order, translations after every transcription |
| `page_identified` | bool | editions only: `false` for an edition hit whose page could not be named. It is a result of its own: its `uid` is the edition's own identifier, not a page uid (read it with `version`), and `locator.p_num` is `null`. |
| `edition` | object \| null | editions only: the best member's edition record, `null` when the automatic transcription leads. `{kind, id, version, sys_id, located, cross_page, credit, relation, language}`: `version` (`fgp:<id>` / `pgp:<id>`) reads that edition with `GET /api/browse?version=`; `credit` is `{en, he}`, whom to credit for the text; `relation` is `edition` or `translation` (a modern translation of the manuscript's text, never its own words); `language` is a translation's language as its source names it (`English`, `Hebrew`), `null` for an edition or when unnamed. |
| `members` | list of objects | editions only: every matching text of this page, best first (the automatic transcription and each edition or translation), each `{source, uid, locator, snippet, match_terms, edition}` (`edition` is `null` for the automatic transcription). A page found only in the automatic transcription still has one member. A result that folded others in (`also_in`) adds their members after its own: each member's `locator` and `edition.located` say where that member's match is, which need not be this page or manuscript. |
| `also_in` | list of objects | editions only, when present: other manuscripts in which the same edition text matched, folded into this result, each `{sys_id, shelfmark}` |

### Request echo

`request` on a `/api/search` response always has these eight keys:

| Key | Notes |
| --- | ----- |
| `search_mode` | as sent, never changed |
| `responsa_options` | as sent (all four flags, defaults filled in); `null` outside `responsa` |
| `responsa_options_effective` | the flags the engine applied after the Responsa cascade; the same as `responsa_options` when nothing stepped down; `null` outside `responsa` |
| `gap` | as sent |
| `limit` | as sent |
| `limit_effective` | the number of results the response may carry: `limit` (at most 100), or for `fuzzy` the `limit` sent or, without one, the widened default |
| `filters` | the filters after validation, or `null` |
| `offset` | the position of the first result of this page in the whole list: `0` without a `cursor` |

Some requests add keys: `near_spellings` (with `catalog`, and with `title` when it was sent),
`include_translations` (with `catalog`), and `sources` with `sources_effective` (when `sources` was
sent or the editions were read). `sources_effective` is what was searched: `all`, `editions`,
`editions_translations`, `translations` or `automatic`.

When the Responsa cascade steps an option down, the response says so twice: the two
`responsa_options` keys differ, and `warnings[]` holds a `query_downgraded: <reason>` string (the
reason's wording varies). For example, after `ja: true` was disabled for a query:

```json
{
  "request": {
    "search_mode": "responsa",
    "responsa_options":           {"variants": true, "ja": true,  "flex_spacing": false, "bidirectional": false},
    "responsa_options_effective": {"variants": true, "ja": false, "flex_spacing": false, "bidirectional": false},
    "gap": 5,
    "limit": 25,
    "limit_effective": 25,
    "filters": null,
    "offset": 0
  },
  "warnings": ["query_downgraded: Judeo-Arabic expansion disabled for this query."]
}
```

Programs should branch on the difference between the two keys; show the warning's text to people.

### Paging

A search returns at most `limit` results (100, or `SEARCH_API_FUZZY_MAX_LIMIT` for `fuzzy`), and
`total` says how many matched. To read further, send the same request again with `cursor` set to
the response's `next_cursor`, and repeat until `next_cursor` is `null`:

```bash
curl -s -X POST https://genizahsearch.com/api/search \
  -H "Content-Type: application/json" \
  -d '{"query": "שלום", "search_mode": "exact", "limit": 100, "cursor": "NEXT_CURSOR"}'
```

- **The same search.** A cursor belongs to the search it came from: send the same `query`,
  `search_mode`, `gap`, `filters`, `sources` and options with it. Only `limit`, the page size, may
  change between pages. Anything else is 400 `cursor_mismatch`; a cursor the server did not give,
  or one changed in any way, is 400 `invalid_cursor`. Treat it as opaque.
- **No row twice, none skipped.** The pages are slices of one list in one order: concatenated, they
  are the list one request would return. `total` is the same on every page, `count` is this page's
  results and `request.offset` is the position of its first result.
- **One index.** A cursor names the index it was read from. When the index or the data the search
  reads changes, or the server restarts, its cursors expire: 409 `cursor_expired`, and the search
  starts again without a cursor. A cursor is not a lasting bookmark.
- **How deep.** A cursor reaches the first `SEARCH_API_MAX_DEPTH` results (default 1,000; never
  fewer than one request of the mode may return; `catalog` at most 5,000), reported as
  `limits.search_max_depth`. The page that reaches it carries the warning `paging_depth_reached`
  when more matched, and no `next_cursor`. Narrow the query or add filters to see the rest.
- **What a page costs.** Each page is one request against the per-minute limit and the daily
  budget (see [Rate limits and budgets](#rate-limits-and-budgets)), whether the server runs the
  search again or answers from its cache.
- **Only complete results page.** A search cut off by its time limit, one whose editions could not
  be searched (`editions_skipped`), or one whose index changed while it ran has no fixed order past
  what it returned: it gives no `next_cursor`. If a later page's search comes back that way, the
  answer is 503 `paging_interrupted` with `Retry-After`: send the same request again. A search that
  reached its candidate limit (`results_cut_off` with `total` as a lower bound) does page, and every
  page carries the warning.

**The cache.** The server keeps the complete results of recent searches for a few minutes
(`SEARCH_API_CACHE_TTL`, default 300 seconds, reported as `limits.search_cache_ttl_seconds`), so a
repeated request or the next page is usually answered without searching again. A cached answer is
the same as a fresh one, apart from `generated_at`. Nothing that depends on who asks is involved:
the API has no signed-in users.

### Order and `score`

The results come in the order the server ranks them, which is not always the order of `score`:

- **The automatic transcriptions alone** (`sources="automatic"`, or where the editions are not
  searched): pages found on their own come first, by relevance (`score`, highest first); then
  matches found in a manuscript's text read whole (across a page break, for example), whatever
  their score; then pages of the older transcription set. A `responsa` query whose every word
  holds `*` is ordered by the number of matches on the page, then by shelfmark.
- **With the scholarly editions** (`sources` `all`, `editions`, `editions_translations`,
  `translations`, where the server searches them): one result per page, ordered by reciprocal rank
  fusion of the page's best rank in the automatic transcriptions and in the editions (each rank `r`
  adds `1/(60 + r)`). A result's `score` is its best member's score in that member's own index;
  the two indexes' scores are not on one scale, so `score` can rise down the list.
- **`fuzzy`**: by relevance, but its scores are fixed weights by spelling distance, so many results
  share one score and their order among themselves is the index's.
- **`title` and `shelfmark`**: shelfmark order. **`catalog`**: the catalogue search's own order,
  manuscripts found only through a near spelling last. None of the three is scored (`score` is `0`).

To compare results across a list, use their position (`request.offset` plus the index in
`results`), not `score`.

## Endpoint: GET /api/browse

One manuscript page: its text, metadata from PGP, FJMS and the NLI catalogue, and its image. All
input is in query parameters; an unknown parameter is 400 `invalid_request`.

| Parameter | Type | Notes |
| --------- | ---- | ----- |
| `sys_id` | string, required | The manuscript's system number, digits only, as in a search result's `locator.sys_id`; spaces around it are ignored. Empty → 400 `invalid_request`. A shelfmark is refused: a `sys_id` that is not all digits, or a `shelfmark=` parameter, is 400 `invalid_request` whose message gives `/manuscript?shelfmark=<shelfmark>` and the shelfmark search (`POST /api/search` with `"search_mode": "shelfmark"`, whose results carry `locator.sys_id`). |
| `uid` | string | `IE{N}_P{M}_FL{K}` from a search result: the preferred way to name a page. |
| `p_num` | integer `>= 1` | The page number, counting from 1, with `volume_ie` where the manuscript has several volumes. `page` is accepted as another name for it. |
| `volume_ie` | string | The IE (volume) of a manuscript with several volumes, e.g. `IE166947730`; ignored for a manuscript with one. |
| `fl_id` | string | The page's FL number, with or without its `FL` prefix (`FL166947733` or `166947733`). |
| `version` | string | `fgp:<id>` or `pgp:<id>`: a scholarly edition or translation of this manuscript, from a search result's `edition.version`. |
| `text_cap` | integer `100..10000` | Characters of text to return; default `SEARCH_API_BROWSE_TEXT_CAP` (4,000). |

A `p_num`, `page` or `text_cap` that is not an integer, or out of range, is 400 `invalid_request`.

### Locating a page

1. **`uid`** — the page the uid names. After resolving it the server checks that the page belongs
   to `sys_id`, and answers 404 `manuscript_page_not_found` when it does not.
2. **`p_num`** (and `volume_ie`) — that page of the manuscript.
3. **`fl_id`** — the page with that FL number.
4. **`version`** — that edition's (or translation's) own text, whole, with `text_source`
   `fgp_edition`, `pgp_edition`, `fgp_translation` or `pgp_translation`, and an `edition` object in
   the response. The page is the one `uid`, `p_num` or `fl_id` names; without them, the edition's
   own page when it was identified, else the manuscript's first page with the warning
   `page_not_identified`. An edition that is not of this manuscript is 404 `edition_not_found` (take
   `version` and `sys_id` from the same search result); where the editions are not searched, 400
   `editions_unavailable`.
5. **None of these** — page 1.

When a manuscript has several volumes and the request names neither a volume nor a page by `uid`
or `fl_id`, the server picks the default volume and adds a `volume_ie_defaulted` warning naming it.

Given with `uid`, the parameters `p_num`, `volume_ie` and `fl_id` must agree with it (write
`fl_id` with its `FL` prefix then); `page` and `p_num` must agree with each other.

| Request | Result |
| ------- | ------ |
| `?sys_id=990051245800205171&uid=BAD_FORMAT` | 400 `locator_conflict` (the uid is malformed) |
| `?sys_id=990051245800205171&uid=IE166947730_P000001_FL166947733&p_num=2` | 400 `locator_conflict` (the uid names page 1) |
| `?sys_id=990051245800205171&uid=IE166947730_P000001_FL166947733&volume_ie=IE164991204` | 400 `locator_conflict` (the uid names another volume) |
| `?sys_id=990051245800205171&uid=IE166947730_P000001_FL166947733&fl_id=FL166947735` | 400 `locator_conflict` (the uid names another FL) |
| `?sys_id=990051245800205171&page=2&p_num=3` | 400 `locator_conflict` |
| `?sys_id=990051188650205171&uid=IE166947730_P000001_FL166947733` (a uid of another manuscript) | 404 `manuscript_page_not_found` |

### Response example

```json
{
  "schema_version": 1,
  "source": "browse",
  "generated_at": "2026-11-30T12:35:00Z",
  "locator": {
    "uid": "IE166947730_P000001_FL166947733",
    "sys_id": "990051245800205171",
    "volume_ie": "IE166947730",
    "p_num": 1,
    "fl_id": "166947733"
  },
  "shelfmark": "T-S 13J13.3",
  "title": "...",
  "library": {"code": "CUL", "name": "Cambridge University Library"},
  "text": "<the PGP transcription, cut at text_cap characters>",
  "text_source": "pgp_transcription",
  "text_truncated": false,
  "metadata": {
    "pgp":  {"description": "...", "tags": ["order of payment"], "document_type": "Letter",
             "languages_primary": ["Hebrew", "Judaeo-Arabic"], "languages_secondary": ["Arabic"],
             "doc_date_original": "Elul 1427", "doc_date_standard": "1116-08-11/1116-09-08",
             "inferred_date_display": null, "pgpid": 946,
             "pgp_url": "https://geniza.princeton.edu/documents/946/",
             "transcription_source": "...", "doc_relation": "Digital Edition",
             "fragments": [{"shelfmark": "T-S 13J13.3", "sys_id": "990051245800205171"}]},
    "fjms": {"source_names": ["..."], "has_measurements": false, "has_visual_suggestions": false},
    "nli":  {"physical_metadata": {"material": "...", "size": "...",
                                   "num_folio": "...", "num_bifolio": "..."},
             "folio": {"fl_id": "166947733", "folio_label": "...", "thumb_url": null}}
  },
  "image": {
    "url": "/api/nli_image_by_sysid/990051245800205171?page=0",
    "provider": "nli",
    "sources": [
      {"url": "/api/nli_image_by_sysid/990051245800205171?page=0", "provider": "nli",
       "role": "iiif_proxy", "kind": "image", "fl_id": "166947733", "folio_label": null}
    ]
  },
  "warnings": []
}
```

### Top-level fields

| Name | Type | Notes |
| ---- | ---- | ----- |
| `schema_version` | integer | `1` |
| `source` | string | `"browse"` |
| `generated_at` | string | ISO-8601 UTC |
| `locator` | object | `{uid, sys_id, volume_ie, p_num, fl_id}` of the page served. Here `p_num` is an integer and `fl_id` is the FL number without its prefix. |
| `page_indexing` | string | always `"1-based"` |
| `is_synthetic` | bool | as on search items; when `true`, `metadata.nli` is usually `null` |
| `shelfmark` | string | the shelfmark for display |
| `title` | string | the manuscript's title; may be empty |
| `library` | object | `{code, name}` |
| `text` | string | the page's text (see `text_source`), cut at a word boundary to `text_cap` characters; a cut ends with `…` |
| `text_source` | enum | where `text` comes from: see [`text_source` enum](#text_source-enum) |
| `text_truncated` | bool | `true` when `text` was cut; a `transcription_truncated` warning says the same |
| `automatic_text` | object | only on a page whose automatic text is not MiDRASH-v0.8's, because v0.8 has none: `{name, added}`, the transcription's name (`Dicta`) and the month it was added |
| `metadata.pgp` | object \| null | the Princeton Geniza Project's data for the page's document: `description`, `tags`, `document_type`, `languages_primary`, `languages_secondary`, `doc_date_original`, `doc_date_standard`, `inferred_date_display`, `pgpid`, `pgp_url`, `transcription_source` (the citation of the transcription, when supplied), `doc_relation` and `fragments`. `null` when PGP has no document for the page, or when the lookup failed or timed out (then a warning names the source). |
| `metadata.pgp.languages_primary`, `languages_secondary` | lists of strings | the document's languages, one name each: `["Hebrew", "Judaeo-Arabic"]` |
| `metadata.pgp.fragments` | list | the PGP document's fragments in PGP's order, this manuscript among them, each `{shelfmark, sys_id}` (`sys_id` is `null` where the fragment has no record here). More than one means the document is a join: a `pgp_transcription` is then the text of the whole document, and may include what is written on the other fragments. A failed lookup makes `metadata.pgp` `null` with `enrichment_failed`, never a list of one. |
| `metadata.fjms` | object \| null | `{source_names, has_measurements, has_visual_suggestions}` from FJMS, or `null` |
| `metadata.nli` | object \| null | `{physical_metadata, folio}` from the NLI catalogue, or `null`. `physical_metadata` is `{material, size, num_folio, num_bifolio}` and `folio` is `{fl_id, folio_label, thumb_url}`; either may be `null`. |
| `image` | object | `{url, provider, sources[]}`: see [Images](#images) |
| `edition` | object | only with `version`: `{kind, id, version, credit, page_identified, relation, language}`. Its `page_identified` is the edition's, not a search item's: `true` only when the index places the whole text on one named page, `false` when it places the text over several pages (recto and verso, or the fragments of a join), places only part of it, or none. It stays as it is when another page is asked for, and a search item's `page_identified` says where its match is. A `pgp` edition also has `fragments`, the fragments of the edition's own PGP document (more than one is a join, whose edition is the whole document's text); it is `null`, with an `enrichment_failed` warning whose source is `edition`, when they could not be read. |
| `warnings` | array | see [Warnings array](#warnings-array) |

Credit the text you show by `text_source`: a `pgp_transcription` by `metadata.pgp.transcription_source`
and `doc_relation` (the selected PGP document's own credit, not every scholar listed for the
manuscript), an edition or translation by `edition.credit`, and the automatic transcription
(`snippet`) by MiDRASH (see [Attribution & Citation](#attribution--citation)).

### `text_source` enum

- `pgp_transcription` — `text` is the PGP transcription of the page's document section.
- `snippet` — `text` is the page's automatic (machine) transcription from the search index, not a scholarly transcription. It is MiDRASH-v0.8's unless `automatic_text` names another. A `[…]` can stand for a piece of another manuscript's text that was taken out of the page.
- `none` — no text for this page; `text` is empty.
- `fgp_edition` / `pgp_edition` — the request named a scholarly edition (`version`); `text` is that edition, whole, and `edition.credit` names whom to credit.
- `fgp_translation` / `pgp_translation` — the request named a translation (`version`); `text` is that translation, whole: a modern translation, not the manuscript's words.

### Images

`image.url` and every `image.sources[].url` are server-relative paths on the API host that proxy
the library's image service; they are not links to the library. The server does not check them,
so a URL may fail or time out at the library's end. `image.url` is `null` where no image route is
known to answer: Oxford, Mosseri, Lehmann and Geneva manuscripts, a later volume of a Manchester
manuscript whose page offset is unknown, and a volume the server cannot tell apart.
`image.sources` may be `[]`.

Each source is `{url, provider, role, kind, fl_id, folio_label}`. `role` is `iiif_proxy` (the
page's image), `companion_folio` (a further image of the leaf) or `external_viewer` (the library's
own viewer page, with `kind: "viewer"`; the others have `kind: "image"`). `provider` is a lowercase
code such as `nli`, `manchester`, `cambridge` or `<library>_viewer`.

### Enrichment failures

`metadata.pgp`, `metadata.fjms` and `metadata.nli` are fetched independently, each with its own
timeout (`SEARCH_API_BROWSE_TIMEOUT`, 1 s). One that times out or fails is `null`, and
`warnings[]` gets `{"code": "enrichment_timeout", "source": "pgp"}` or
`{"code": "enrichment_failed", "source": "pgp"}` (source `pgp`, `fjms` or `nli`); the response is
still 200 and the rest of it is usable.

The page itself must load within `SEARCH_API_BROWSE_CORE_TIMEOUT` (2 s), or within
`SEARCH_API_BROWSE_CORE_WARMUP_TIMEOUT` (45 s) while a freshly started server is still loading its
page map; past that the answer is 504 `core_timeout`.

## Endpoint: POST /api/parallels

Composition parallels: the manuscripts whose text shares passages with a text you send. The body is
a JSON object; an unknown field is 400 `invalid_request`. The mode field is named `mode`, not
`search_mode`.

### Request example

```json
{
  "text": "<the composition text — up to 20000 chars>",
  "chunk_size": 5,
  "mode": "variants",
  "max_freq": 50,
  "boundary_mode": "combined",
  "filters": {
    "domains": ["Piyyut"]
  }
}
```

### Request fields

| Name | Type | Constraint | Default | Notes |
| ---- | ---- | ---------- | ------- | ----- |
| `text` | string \| null | 1–20,000 characters after trimming | required unless `witnesses` is sent | Empty after trimming → 400 `composition_required`; longer → 400 `composition_too_long`. Sending both `text` and `witnesses` → 400 `witnesses_and_text_conflict`; sending neither field → 400 `invalid_request`. |
| `chunk_size` | integer | `2..20` | `5` | Words per sliding chunk. A text with fewer words is searched as one chunk of all its words, with the warning `text_shorter_than_chunk_size`; a text under 2 words is not searched, with the warning `text_too_short`. `request.chunk_size` keeps the value sent; the warning carries `effective_chunk_size`. |
| `mode` | enum | `exact \| variants \| fuzzy` | `"exact"` | How each chunk matches: `exact` the words as typed, with no spelling variation; `variants` the website's Basic level (the 30 most frequent letter-confusion pairs, one change per word); `fuzzy` approximate spellings. The website's higher variant levels are not offered here. |
| `max_freq` | number \| null | `>= 1` | `null` | A **document count**, not a ratio: a chunk matching more than `max_freq` documents (pages) is treated as too common, and its hits go to `filtered[]`. `null` turns this off. **Its effective range is `[1, 50)`**: each chunk retrieves at most 50 hits, so any value of 50 or more never fires and behaves like `null`. It counts hits within that top 50, not across the corpus. A value below 1 is 400 `invalid_request`. |
| `boundary_mode` | enum | `full \| boundary \| combined` | `"full"` | Chunk boundaries: `full` any position, `boundary` aligned with the text's line breaks, `combined` boundaries preferred. The other boundary settings keep their defaults, reported in `request.boundary_options`. |
| `filters` | object \| null | as on `/api/search` | `null` | See [Filters](#filters). |
| `method` | enum | `chunk \| passage` | `"chunk"` | `chunk`: the sliding-window word search described here. `passage`: letter-level matching (beta), see [`method='passage'`](#methodpassage-beta). |
| `witnesses` | array \| null | 1 to `SEARCH_API_PASSAGE_MAX_WITNESSES` (default 25); `method='passage'` only | `null` | Several witnesses of one work, each searched separately and the rankings merged: see [Multi-witness search](#multi-witness-search-witnesses-beta). |
| `sort` | enum \| null | `fused \| best_match \| witness_count`; needs `witnesses` | `null` (`fused`) | The order of the groups in a multi-witness search. Without `witnesses` → 400 `sort_requires_multi_witness`. |

`/api/search` and `/api/parallels` name their mode field differently (`search_mode`, `mode`), and
their values differ: both take `exact`, `variants` and `fuzzy`; `variants_extended`, `responsa`,
`title`, `shelfmark` and `catalog` exist only in `/api/search`.

### Response example

```json
{
  "schema_version": 1,
  "source": "parallels",
  "generated_at": "2026-11-30T12:36:00Z",
  "count": 1,
  "warnings": [],
  "results": [
    {
      "uid": "IE164991204_P000001_FL164991206",
      "locator": {
        "sys_id": "990051188650205171",
        "volume_ie": "IE164991204",
        "p_num": "1"
      },
      "score": 8.42,
      "matches": [
        {
          "chunk_index": 0,
          "score": 4.21,
          "source_chunk_text": "...input text chunk...",
          "manuscript_snippet": "...matched manuscript text..."
        }
      ]
    }
  ],
  "filtered": [],
  "request": {
    "mode": "variants",
    "chunk_size": 5,
    "max_freq": 50,
    "boundary_options": {
      "boundary_mode": "combined",
      "boundary_delimiter": "\n",
      "boundary_boost": 1.5,
      "min_boundary_matches": 0,
      "min_delimiter_distance": 3
    },
    "method": "chunk",
    "limit_effective": 1,
    "filters": {"domains": ["Piyyut"]}
  }
}
```

### Response fields

| Name | Notes |
| ---- | ----- |
| `schema_version`, `source`, `generated_at`, `warnings` | as on `/api/search` (`source` is `"parallels"`) |
| `source_text` | the text searched (empty for a multi-witness search) |
| `chunk_size`, `mode`, `max_freq`, `boundary_options` | the chunk settings applied. With `method='passage'`, `chunk_size`, `max_freq` and `boundary_options` are `null` and `mode` reads `"exact"`; read `request.method` and `request.passage_policy` instead. |
| `count`, `total` | always equal: the number of groups in `results[]` |
| `results` | one group per manuscript, at most 200, best first. Each item has the fields of a search result (see [Response item fields](#response-item-fields); there is no `metadata`, no `chunk_count` and no `aggregate_score`) plus `matches[]`, and `witness_fusion` on a multi-witness search. The item's `score` is the sum of the scores of its rows. |
| `results[].matches` | `{chunk_index, source_chunk_text, manuscript_snippet, score}` for each match: `chunk_index` is the chunk's position in your text (`null` when unknown), `source_chunk_text` that chunk of your text, `manuscript_snippet` the matched manuscript text and `score` that match's score. |
| `filtered` | always present, possibly empty; the same item shape. With `method='chunk'`, the groups whose chunks were all too common under `max_freq`; with `method='passage'`, rows set aside as duplicate photographs (see below). |
| `request` | the effective request (see [Request echo](#request-echo-1)) |

The response holds at most 200 groups. When more matched, the top 200 are returned and
`warnings[]` holds the bare string `"truncated_to_200"`.

### Request echo

The number of keys in `request` depends on the method:

| Configuration | Keys |
| ------------- | ---- |
| `method='chunk'` (default) | 7: `mode`, `chunk_size`, `max_freq`, `boundary_options`, `method`, `limit_effective`, `filters` |
| `method='passage'` | 9: the seven, plus `passage_policy` and `passage_report` |
| `method='passage'` with `witnesses` | 11: the nine, plus `witnesses` and `sort` |

| Key | Notes |
| --- | ----- |
| `mode`, `chunk_size`, `max_freq` | as sent; `null` with `method='passage'` |
| `boundary_options` | the five boundary settings applied: `boundary_mode`, `boundary_delimiter`, `boundary_boost`, `min_boundary_matches`, `min_delimiter_distance`; `null` with `method='passage'` |
| `method` | always present (`"chunk"` when omitted), so you can tell which engine answered |
| `limit_effective` | the number of matching **rows** behind the groups (at most 200 groups). It is not the group count (that is `count`) and is normally larger: in the Quick Start, 183 rows made 108 groups. |
| `filters` | the filters after validation, or `null` |
| `passage_policy` | `method='passage'` only: the policy that drove the search (`policy_id`, `min_span`, `regime`, `posting_budget`, ...) |
| `passage_report` | `method='passage'` only: the budget accounting of the search (postings, candidates, verification counts) |
| `witnesses` | with `witnesses` only: `{requested, searched, labels}`, where each label is `{id, label, kind, resolved}`. A witness's text is never echoed. |
| `sort` | with `witnesses` only: the order asked for (`"fused"` when omitted); `sort_not_applied` reports when it could not be applied |

There is no `search_mode`, `gap` or `responsa_options` in this echo.

### `method='passage'` (beta)

A letter-level matching engine, tolerant of OCR/HTR noise and reflowed line breaks, over the same
response shape (`results[]`, `filtered[]`, `matches[]`, `locator`). A client that does not read
`request.method` cannot tell the two methods apart by shape alone. The website calls this method
"Letter-level search"; the request value stays `passage`.

- **Availability.** It needs `PASSAGE_PARALLELS_ENABLED` and a loaded passage index; otherwise
  `method='passage'` is 503 `passage_unavailable`, never a silent fall-back to `chunk`.
  `GET /api/capabilities` reports it (`features.passage`, `parallels.methods`) as a cheap check,
  but the 503 stays authoritative: a deployment's switches can change between the two calls.
- **The Genizah corpus only.** The passage index holds no records of the local "My Library" corpus.
  `filters.library` containing `"LOCAL"` in include mode is 400 `passage_scope_unsupported`;
  excluding `"LOCAL"` is accepted and changes nothing.
- **No chunk settings.** The passage engine has no sliding chunk, no letter-confusion variants, no
  per-chunk frequency and no text boundaries. A non-default `chunk_size` (other than 5), `mode`
  (other than `"exact"`), `max_freq` (other than `null`) or `boundary_mode` (other than `"full"`)
  is 400 `passage_option_unsupported`. The response reports `request.passage_policy` and
  `request.passage_report` in their place.
- **Span-shaped `matches[]`.** Each accepted contiguous span of matched text on a page is one
  entry, so the number of spans is `len(item["matches"])`. `chunk_index` is the span's position in
  your text. `score` counts matched letters on your text's side (spaces, marks, punctuation and
  digits removed) and is **not comparable with the `chunk` method's score**, which counts
  characters of the manuscript's matched spans. Rank within each method; never pool or sort a
  mixed list by `score`.
- **Filtering.** `filters` applies as with `chunk`. Rows that appear to photograph the same
  physical page as a higher-scoring row are moved to `filtered[]`, not deleted, and counted in a
  `duplicate_photography_demoted` warning. A row whose display text cannot be read is dropped
  (in neither list) and counted in a `passage_text_lookup_failed` warning.
- **Truncation.** When the candidate pool or the verification pass reaches its budget,
  `warnings[]` holds `passage_results_truncated` with `candidates_truncated`, `verify_truncated`,
  `verified` and `candidates`. Candidates are verified strongest first, so read it as "checked
  `verified` of `candidates`".
- **Timeout and concurrency.** Its own ceiling, `SEARCH_API_PASSAGE_TIMEOUT` (30 s); past it, 504
  `core_timeout`. Its own concurrency budget, `SEARCH_API_PASSAGE_CONCURRENCY` (4); when it is
  full, 503 `passage_search_busy` with `Retry-After: 5`.
- Results are grouped and capped at 200 manuscripts, as with `chunk`.

### Multi-witness search (`witnesses`, beta)

One work survives in many manuscripts, and no single witness of it retrieves every other. Send
several witnesses of one work as `witnesses` instead of `text`; each is searched separately and the
rankings are merged.

```json
{
  "method": "passage",
  "witnesses": [
    {"label": "T-S H6.37", "text": "..."},
    {"label": "T-S K8.26", "text": "..."},
    {"label": "promoted from results", "raw_header": "990052326940205171_IE167876818_P000001_FL167876820"}
  ]
}
```

- **Each entry** needs exactly one of `text` (a pasted witness, at most 20,000 characters; longer
  is 400 `witness_too_long`) and `raw_header` (a page's full header, `<sys_id>_<uid>`, for example
  a result's `locator.sys_id` and `uid` joined by `_`; the server reads that page's text, which
  keeps follow-up requests small). Both or neither is 400 `invalid_request`. `label` (optional, at
  most 200 characters) is echoed back and never used for matching.
- **Do not join witnesses into one `text`.** The passage engine spends one posting budget per
  query, so one long joined query finds fewer manuscripts than its best single witness alone.
  `witnesses` with `method='chunk'` is 400 `witnesses_require_passage_method`: the chunk engine
  looks each chunk up independently, so joining the witnesses into `text` there finds the same
  manuscripts at lower cost.
- **Ranking.** The witnesses' rankings are merged by Reciprocal Rank Fusion (k = 60), not by
  score: a passage score counts matched letters of the query, so a long witness outscores a short
  one whatever the quality of the match. Each group in `results[]` gains `witness_fusion`:

```json
"witness_fusion": {
  "witness_count": 4,
  "witness_ids": ["w1", "w3", "w5", "w7"],
  "fusion_score": 0.0621,
  "best_witness_score": 880.0
}
```

- `witness_count` is the union of the witnesses across the group's rows: a manuscript found on
  three pages by one witness counts one witness. Witness ids are `w1`, `w2`, ... in request order.
- `best_witness_score` is the strongest single match any witness made on this manuscript. It may
  belong to a witness whose span no returned row shows: each row carries the label, highlighted
  span and `score` of the witness that ranked it best.
- `score` (the rows' and the item's) stays matched letters, as on every method, while the array is
  ordered by `witness_fusion.fusion_score`. Re-sorting by `score` therefore gives another order;
  use `fusion_score` to reproduce the order returned.
- **`sort`** orders the groups by a field of the same response:

| `sort` | orders groups by | ties broken by |
| ------ | ---------------- | -------------- |
| `fused` (default) | `witness_fusion.fusion_score` | the order the groups were formed in (the array already arrives in it) |
| `best_match` | `witness_fusion.best_witness_score`: the strongest single match any witness made | the summed `score` |
| `witness_count` | `witness_fusion.witness_count` | the summed `score` |

- `sort` reorders the groups the response already holds; it does not choose them. The 200-group
  cap is applied by `fusion_score` first, so `best_match` and `witness_count` order the fused top
  200. To widen the result, send more or better witnesses.
- When fewer than two witnesses resolve, nothing is fused: the array is ordered by score and
  `warnings[]` holds `sort_not_applied` (with `sort`, `requested` and `reason`), while
  `request.sort` still echoes what was asked for.
- **Partial resolution is normal.** A `raw_header` that does not resolve, or resolves to a page
  over the length cap, is skipped and reported in a `witness_ref_unresolved` warning; an entry whose
  text repeats an earlier witness's is skipped and reported in `witness_duplicate_skipped`. The
  others still run, and `request.witnesses` gives `requested` and `searched`. Only when no entry
  resolves is the request refused, with 400 `witnesses_required`.
- **Cost.** One request takes one passage concurrency slot, and the witnesses are searched one
  after another inside it, under the same `SEARCH_API_PASSAGE_TIMEOUT` as a single text. A list
  longer than `SEARCH_API_PASSAGE_MAX_WITNESSES`, or whose projected cost (0.8 s a witness) exceeds
  that ceiling, is refused up front with 400 `too_many_witnesses`. `GET /api/capabilities` reports
  the largest list that would be accepted as `parallels.max_witnesses`. A background job is not
  held to the projected-cost check.
- **Availability.** It needs `PASSAGE_MULTI_WITNESS_ENABLED` and `method='passage'` to be
  available; otherwise 503 `passage_multi_witness_unavailable`. `GET /api/capabilities` reports it
  as `features.passage_multi_witness`; the 503 stays authoritative.

## Endpoint: GET /api/capabilities

Which optional features are live on this deployment, with its current limits and timeouts. It loads
no index, reads no database and runs no search, so call it once and branch on the result rather
than probing with a real search and reading the failure.

It shares the access-mode check and error envelope of the other endpoints
(`SEARCH_API_MODE=disabled` is 503 `disabled`; `localhost-only` is 403 `localhost_only` for other
callers) and has its own per-minute bucket. It does not count toward the daily budget.

**It never advertises a feature whose switch is off.** When `method='passage'` is unavailable,
`"passage"` is absent from `parallels.methods`. Every value is a snapshot of the moment of the
request: a deployment's switches and settings can change before your next call.

### Request

No parameters, no body.

```bash
curl -s https://genizahsearch.com/api/capabilities | python -m json.tool
```

### Response example

```json
{
  "schema_version": 1,
  "request": {},
  "api_version": "11.5.0",
  "endpoints": ["/api/search", "/api/browse", "/api/parallels", "/api/capabilities", "/api/criteria"],
  "search_modes": ["exact", "variants", "variants_extended", "responsa", "title", "shelfmark", "fuzzy"],
  "background_job_modes": ["variants_extended"],
  "features": {
    "passage": true,
    "passage_multi_witness": true
  },
  "parallels": {
    "methods": ["chunk", "passage"],
    "chunk_modes": ["exact", "variants", "fuzzy"],
    "multi_witness": true,
    "max_witnesses": 25,
    "max_witness_chars": 20000,
    "sorts": ["fused", "best_match", "witness_count"]
  },
  "limits": {
    "search_requests_per_minute": 120,
    "browse_requests_per_minute": 120,
    "parallels_requests_per_minute": 120,
    "capabilities_requests_per_minute": 120,
    "criteria_requests_per_minute": 120,
    "heavy_concurrency": 2,
    "passage_concurrency": 4,
    "interactive_concurrency": 2,
    "daily_requests_per_address": 2000,
    "search_max_depth": 1000,
    "search_cache_ttl_seconds": 300
  },
  "timeouts": {
    "search_core": 30.0,
    "variants": 60.0,
    "fuzzy": 110.0,
    "parallels": 110.0,
    "passage": 30.0,
    "browse": 1.0,
    "browse_core": 2.0,
    "browse_core_warmup": 45.0
  }
}
```

### Field semantics

| Field | Meaning |
| ----- | ------- |
| `schema_version` | Always `1`. |
| `request` | Always `{}`: this endpoint takes no input. |
| `api_version` | The website release this deployment runs, read live. Not the same thing as `schema_version`. |
| `endpoints` | The five paths, as absolute `/api/...` strings. |
| `search_modes` | The `search_mode` values `POST /api/search` accepts here, in the order of the request-field table. `catalog` is listed only where the catalogue text search is served. |
| `background_job_modes` | The `search_mode` values accepted only by `POST /api/search/jobs` (synchronously they are 400 `background_job_required`). |
| `features.passage` | Whether `method='passage'` is available: switched on and its index loaded. |
| `features.passage_multi_witness` | Whether multi-witness search is available: switched on, and `features.passage`. |
| `parallels.methods` | `["chunk"]`, or `["chunk", "passage"]` when `features.passage` is `true`. |
| `parallels.chunk_modes` | The `mode` values `method='chunk'` accepts. |
| `parallels.multi_witness` | The same as `features.passage_multi_witness`. |
| `parallels.max_witnesses` | The largest witness list a request would be accepted with: the lower of `SEARCH_API_PASSAGE_MAX_WITNESSES` (default 25) and what the passage ceiling can afford at 0.8 s a witness. At the defaults that is 25 (30 / 0.8 = 37); at a 10 s ceiling it is 12. `0` means the ceiling cannot afford one witness. |
| `parallels.max_witness_chars` | The length cap of one pasted witness (20,000 characters); one over it is 400 `witness_too_long`, however many were sent. |
| `parallels.sorts` | The three `sort` values, or `[]` when `parallels.multi_witness` is `false`. |
| `limits.*` | The per-minute limit of each endpoint's bucket (`SEARCH_API_RATE_LIMIT`, counted separately per endpoint); the three concurrency budgets (`heavy_concurrency`, `passage_concurrency`, `interactive_concurrency`) as a request arriving now would face them; and `daily_requests_per_address`, the requests one address may make in a trailing 24 hours across `/api/search`, `/api/browse` and `/api/parallels` together (`0`: no daily budget). `search_max_depth` is the deepest position a search's `cursor` reaches (for `fuzzy`, at least `SEARCH_API_FUZZY_MAX_LIMIT`), and `search_cache_ttl_seconds` how long the server keeps a search's results (`0`: no cache); see [Paging](#paging). |
| `timeouts.*` | The current ceilings in seconds (see [Timeouts and the edge proxy](#timeouts-and-the-edge-proxy)). |
| `timeouts.browse_core_warmup` | The ceiling of the page fetch in `/api/browse` while a freshly started server is still loading its page map; `browse_core` applies only after that. Size a socket timeout from the larger, and reason about steady-state latency from the smaller. |

The JSON above shows the current defaults; a deployment's own values are read from its settings at
request time.

## Endpoint: GET /api/criteria

The manuscript features `filters.criteria` accepts: the sections of the website's "Manuscript
features" panel (FJMS's own section names), each criterion's kind and sources, and every value a
list criterion offers, with how many manuscripts of the whole corpus have it (the manuscripts with
no FJMS catalogue record included). Call it before filtering by a feature, and copy values exactly:
a value it does not list is 400 `unresolvable_filter_value`, never a silent empty result.

It shares the access-mode check and error envelope of the other endpoints and has its own
per-minute bucket; it does not count toward the daily budget. The list is built from the catalogue
data once per server process, so the first call after a restart is slower and later ones are
immediate. It fails closed: when the catalogue data is missing, the list of all manuscripts is not
loaded yet (shortly after a restart), or a read fails, the answer is 503
`filter_vocabulary_unavailable`, never a partial list.

### Request

No parameters, no body.

```bash
curl -s https://genizahsearch.com/api/criteria | python -m json.tool
```

### Response example

Truncated: three of the ten sections and a few values each, with the real figures of the
catalogue as of 2026-11.

```json
{
  "schema_version": 1,
  "request": {},
  "corpus": 255723,
  "uncatalogued": 29169,
  "sections": [
    {
      "key": "period",
      "label_en": "Period of copy",
      "label_he": "תקופת העתקה",
      "criteria": [
        {
          "key": "period",
          "kind": "range",
          "label_en": "Period of copy",
          "label_he": "תקופת העתקה",
          "whole_numbers": true,
          "not_recorded": true,
          "available": true,
          "recorded": 13121
        }
      ]
    },
    {
      "key": "script",
      "label_en": "Script",
      "label_he": "כתיבה",
      "criteria": [
        {
          "key": "style",
          "kind": "list",
          "label_en": "Style",
          "label_he": "כתב",
          "not_recorded": true,
          "available": true,
          "recorded": 45125,
          "values": [
            {"value": "Semi-Cursive", "label_en": "Semi-Cursive", "label_he": "בינוני", "count": 23418},
            {"value": "Square", "label_en": "Square", "label_he": "מרובע", "count": 21270},
            {"value": "_none", "label_en": "Not recorded", "label_he": "ללא רישום", "count": 210598}
          ]
        }
      ]
    },
    {
      "key": "material",
      "label_en": "Material",
      "label_he": "חומר",
      "criteria": [
        {
          "key": "material",
          "kind": "list",
          "label_en": "Material",
          "label_he": "חומר",
          "sources": ["either", "catalogue", "measured"],
          "not_recorded": true,
          "available": true,
          "recorded": 147667,
          "recorded_by_source": {"catalogue": 136546, "measured": 17804},
          "values": [
            {"value": "Paper", "label_en": "Paper", "label_he": "נייר", "count": 106513,
             "count_by_source": {"catalogue": 96761, "measured": 14564}},
            {"value": "_none", "label_en": "Not recorded", "label_he": "ללא רישום", "count": 108056,
             "count_by_source": {"catalogue": 119177, "measured": 237919}}
          ]
        }
      ]
    }
  ]
}
```

### Field semantics

| Field | Meaning |
| ----- | ------- |
| `corpus`, `uncatalogued` | Every corpus manuscript, and how many of them have no FJMS catalogue record. Those have no catalogue values: they match "not recorded", "all except" and measured values, and catalogue width / height for the few (13) that have a catalogue size record. |
| `sections[]` | In the panel's order: `period`, `language`, `script`, `vocalization`, `columns`, `lines`, `status`, `material`, `attributes`, `measured`. |
| `criteria[].key` | The key to send in `filters.criteria`. |
| `kind` | `list` (send `values`) or `range` (send `min` / `max`). |
| `sources` | Only on criteria with two sources (lines, material, width, height): `either` (the default: the catalogue or a measurement), `catalogue` or `measured`. |
| `whole_numbers`, `unit` | Ranges: whether the bounds must be whole numbers, and the unit (`cm`, `mm`, `per 10 cm`, `dpi`). |
| `not_recorded` | Whether the criterion has "nothing recorded" (`"_none"` in a list, `not_recorded: true` on a range). Attributes do not. |
| `available` | `false` when this deployment's catalogue data cannot answer the criterion (catalogue lines and columns, period of copy, vocalization extent and attributes need catalogue data version 5.1.0); then no figures are given, and filtering by it is 503 `filter_unavailable`. |
| `recorded`, `recorded_by_source` | How many corpus manuscripts have the criterion recorded (by source, where it has two). |
| `values[]` | A list's values by manuscript count, then the catalogue's own `Unknown` / `Cannot be determined`, then `_none` (Not recorded). `count` is for source `either`; `count_by_source` gives the other two. The labels are English and Hebrew; send `value`. |

### Manuscript features (`filters.criteria`)

One entry per criterion, keyed as `GET /api/criteria` lists them. The entries combine with AND,
with each other and with the other filters:

```json
{
  "query": "ברוך",
  "search_mode": "exact",
  "filters": {
    "criteria": {
      "style": {"values": ["Square", "Semi-Cursive"]},
      "region": {"values": ["Oriental"], "mode": "except"},
      "lines": {"min": 20, "max": 25, "source": "measured"},
      "period": {"min": 1000, "max": 1200, "not_recorded": true}
    }
  }
}
```

- **Lists** — `{"values": [...], "mode": "only" | "except", "source": ...}`. Any one value
  matches (for Attributes too: any of them). `"only"` is the default. `"except"` is every other
  manuscript of the corpus, including those with nothing recorded unless `"_none"` is among the
  values. A manuscript with several catalogue records matches when any record gives the value.
- **Ranges** — `{"min": n, "max": n, "not_recorded": true | false, "source": ...}`, bounds
  inclusive; either bound may be left out, and reversed bounds are swapped. `not_recorded: true`
  adds the manuscripts with nothing recorded; with no bounds, it selects only those.
- **`source`** — only on criteria with two sources: `either` (default), `catalogue` or `measured`.
- **Measured values** hold on one measured page: every measured condition of a request (lines,
  width, height, written area, margins, line height, density, resolution) must be met by the same
  photographed page; catalogue width and height by the same size record.
- **Period of copy** matches a catalogue record whose copy-date span overlaps the range.
- **Errors:** a malformed entry (an unknown key or field, `mode` on a range, `"_none"` among the
  Attributes, a `source` other than `either` on a criterion with one source, a fractional bound
  where whole numbers are required) is 400 `invalid_request`; a value `GET /api/criteria` does not
  list under the chosen source is 400 `unresolvable_filter_value`; `materials` or
  `date_from` / `date_to` sent together with `criteria.material` / `criteria.period` is 400
  `invalid_combination`; a criterion this deployment cannot answer is 503 `filter_unavailable`, and
  so is any criterion (`materials` and the dates included) in the moments after a restart before
  the list of all manuscripts has loaded. A request is never run without a filter it asked for.

## Background jobs

A search that may outlast a synchronous request can run as a background job. Jobs take exactly the
body of the synchronous endpoint, and their result is that endpoint's own response body and HTTP
status.

| Method and path | Does |
| --------------- | ---- |
| `POST /api/search/jobs` | Submits a `/api/search` body. 202 with `{job_id, state, retention_seconds, status_url, result_url}`. |
| `POST /api/parallels/jobs` | Submits a `/api/parallels` body; the same 202 answer. |
| `GET /api/research/jobs/{job_id}` | The job's status: `{job_id, state, status, progress, result_status}`. |
| `GET /api/research/jobs/{job_id}/result` | The result, once the job has finished. |
| `DELETE /api/research/jobs/{job_id}` | Cancels the job: `{job_id, state}`. |

- `state` is `queued`, `running`, `completed`, `failed` or `cancelled`; `status` is a short
  description, `progress` is `[done, total]`, and `result_status` is the HTTP status of the result
  once the job has finished (`null` before). A job whose endpoint answered with an error is
  `failed`, and its result is that error envelope with its status.
- The body is checked when it is submitted: a body that does not match the endpoint's schema is
  400 `invalid_request`, a coded refusal of the request model (for example `invalid_combination`)
  comes back with its own code, and a body over 64 KiB is 413 `invalid_request`. The endpoint's
  other checks (the per-minute limit, the daily budget, the query checks) run when the job runs,
  and a refusal becomes the job's result.
- Jobs are not held to the synchronous ceilings or the concurrency budgets. They run under the
  website's three-minute search time limit; a job that reaches it returns what it had found, with
  the warning `results_cut_off`. `variants_extended` runs only this way.
- At most two running jobs per client address (more: 429 `research_jobs_busy`) and 32 running jobs
  per server process (more: 503 `research_queue_full`). Finished jobs do not count. Both refusals
  carry `Retry-After` and start nothing: send the same request again after it. Clients that share
  an address share the allowance.
- A job belongs to the client address that submitted it, and its id is unguessable: another
  address gets 404 `job_not_found`. Finished jobs are kept for up to 600 seconds
  (`retention_seconds`), then 404 `job_not_found`; when 512 are kept, or their results fill the
  server's room for them, the oldest go first. Jobs do not survive a server restart.
- Asking for the result too early is 409 `job_pending`; a cancelled job's result is 409
  `job_cancelled`; a job that failed without producing a response is 409 `job_failed`. A result
  over 16 MiB is replaced by 503 `research_result_too_large`.

More on how jobs are run: [research job limits and lifecycle](search-matching-timeouts.md#background-api).

## Drill-down locator round-trip

The `locator` of a `/api/search` or `/api/parallels` result has three keys, `sys_id`, `volume_ie`
and `p_num` (`p_num` a string), for example
`{"sys_id": "990051245800205171", "volume_ie": "IE166947730", "p_num": "1"}`. `fl_id` is not one of
them: it appears only in `/api/browse`'s locator (five keys, `p_num` an integer) and as a browse
query parameter. Each result also carries a top-level `uid` (`IE{N}_P{M}_FL{K}`) when the page is
known.

Given the search response example above, read the first result's `uid` and `locator.sys_id` and
call:

```
GET /api/browse?sys_id=990051245800205171&uid=IE166947730_P000001_FL166947733
```

The browse response (the `/api/browse` example above) gives that page's text, image and metadata
in one call. `uid` with `sys_id` is the safest pair, because the server checks after resolving that
the uid's page belongs to `sys_id`, and answers 404 `manuscript_page_not_found` when it does not.

When a result's `uid` is `null` (the record lacked a complete locator, or a match in a manuscript's
text read whole could not be placed on a page, when `locator` is the manuscript's first page), use
another path:

```
GET /api/browse?sys_id=990051245800205171&volume_ie=IE166947730&p_num=1
GET /api/browse?sys_id=990051245800205171&fl_id=FL166947733
```

Send the values as they are: no normalization is needed.

## Error envelope

`/api/search`, `/api/browse`, `/api/parallels`, `/api/capabilities`, `/api/criteria` and the
background-job routes return their errors in one JSON envelope. Other `/api/*` routes (the image
proxies, for example) keep the framework's default error bodies.

```json
{
  "error": {
    "code": "invalid_combination",
    "message": "responsa_options is only valid when search_mode='responsa'"
  }
}
```

- Every error response is `Content-Type: application/json`, with the status given in
  [Error codes](#error-codes). These endpoints never return a raw 422 validation dump.
- Branch on `code`; `message` is for people and its wording may change.
- `rate_limited` and `daily_limit_reached` (429) and the busy 503s (`search_busy`,
  `heavy_search_busy`, `passage_search_busy`) carry a `Retry-After: <seconds>` header.
- **A structural validation failure adds a third key.** When the body fails validation outright
  (an unknown field, a wrong type, a value not in an enum), the envelope carries `fields`, a list
  of the offending dotted paths, beside `code` and `message`. For example, `POST /api/parallels`
  with an unknown `limit` key returns
  `{"error": {"code": "invalid_request", "message": "Extra inputs are not permitted", "fields": ["limit"]}}`.
  Treat `fields` as present only sometimes.
- **Two failures never reach the envelope.** A wrong HTTP method is 405 with an `Allow` header and
  a `{"detail": ...}` body: `/api/search` and `/api/parallels` take only POST, `/api/browse`,
  `/api/capabilities` and `/api/criteria` only GET. The detail is "Method Not Allowed", except for
  `GET /api/search`, whose detail says to POST a JSON body and where the API is described. And an
  edge proxy in front of the deployment that gives up on a request returns whatever that proxy
  serves, which may be a non-JSON body (see
  [Timeouts and the edge proxy](#timeouts-and-the-edge-proxy)). Branch on the HTTP status before
  you parse the body.

## Error codes

The codes are part of the public contract: renaming one is a breaking change. The authoritative
list is `ERROR_CODES` in [shared/api_errors.py](../shared/api_errors.py); the background-job codes
are at the end of the table.

| Code | HTTP status | Raised when |
| ---- | ----------- | ----------- |
| `invalid_request` | 400 | malformed JSON; a structural validation failure (unknown field, wrong type, value not in an enum; a top-level `mode` gets the hint "unknown field 'mode' — use search_mode instead"); a browse parameter that is not an integer or out of range (`p_num`, `page`, `text_cap`); a shelfmark sent to browse (`shelfmark=`, or a `sys_id` that is not all digits; the message says how to look it up); an empty `sys_id`; `max_freq` below 1; neither `text` nor `witnesses` |
| `invalid_combination` | 400 | a cross-field rejection: see [Cross-field validation rejections](#cross-field-validation-rejections) |
| `invalid_mode` | 400 | reserved; not raised (an unknown mode is `invalid_request`) |
| `query_required` | 400 | `query` empty after trimming |
| `query_too_long` | 400 | `query` over 1,000 characters |
| `limit_too_high` | 400 | `limit` over 100 (non-fuzzy modes) or over `SEARCH_API_FUZZY_MAX_LIMIT` (`fuzzy`); a `limit` over 2,000 is `invalid_request` |
| `unknown_filter_key` | 400 | reserved; not raised (an unknown `filters` key is `invalid_request`) |
| `unresolvable_filter_value` | 400 | a filter value not in the vocabulary (for `filters.criteria`: not among the values `GET /api/criteria` lists for that source) |
| `filter_vocabulary_unavailable` | 503 | the filter vocabulary could not be loaded; `GET /api/criteria` when its list cannot be built |
| `filter_unavailable` | 503 | the filters were valid but could not be applied (the catalogue data is missing, the list of all manuscripts is not loaded yet, or the lookup failed). No `Retry-After`; retry later or send the request without `filters`. Requests without filters, or with `library` filters only, are not affected. |
| `rate_limited` | 429 + `Retry-After` | the endpoint's per-minute bucket for this address is full |
| `daily_limit_reached` | 429 + `Retry-After` | the address has used its trailing-24-hour budget across `/api/search`, `/api/browse` and `/api/parallels` (see [Rate limits and budgets](#rate-limits-and-budgets)) |
| `heavy_search_busy` | 503 + `Retry-After` | the heavy concurrency budget (`variants`, `fuzzy`, chunk parallels) is full; retry shortly |
| `search_busy` | 503 + `Retry-After` | the interactive concurrency budget (`exact`, `title`, `shelfmark`, `responsa`, `catalog` on `/api/search`) is full; retry shortly, or submit the same body to `POST /api/search/jobs`, which this budget does not gate |
| `passage_search_busy` | 503 + `Retry-After` | the passage concurrency budget is full; retry shortly |
| `disabled` | 503 | `SEARCH_API_MODE=disabled` |
| `localhost_only` | 403 | `SEARCH_API_MODE=localhost-only` and the request is not from the server itself |
| `internal_error` | 500 | an unhandled error in the handler |
| `research_worker_stopped` | 503 | the search worker stopped before the search finished (the queue was full, the server was shutting down, or the search exceeded its memory or output allowance); no partial results are returned. Retry later, or narrow the query. |
| `locator_conflict` | 400 | a malformed `uid`; a `uid` that disagrees with `p_num`, `volume_ie` or `fl_id`; `page` and `p_num` with different values |
| `manuscript_page_not_found` | 404 | no such page; or a `uid` whose page belongs to another manuscript than `sys_id` |
| `core_timeout` | 504 | the request outran its ceiling: on `/api/search` the mode's (30 s for `exact`, `title`, `shelfmark`, `responsa` and `catalog`; 60 s for `variants`; 110 s for `fuzzy`), on `/api/parallels` 110 s (`chunk`) or 30 s (`passage`), on `/api/browse` the page fetch's 2 s (45 s while the server warms up). The message names the ceiling and the mode. |
| `composition_required` | 400 | `text` empty after trimming |
| `composition_too_long` | 400 | `text` over 20,000 characters after trimming |
| `passage_unavailable` | 503 | `method='passage'` requested where it is not available |
| `passage_scope_unsupported` | 400 | `method='passage'` with `filters.library` including `"LOCAL"` in include mode |
| `passage_option_unsupported` | 400 | `method='passage'` with a non-default `chunk_size`, `mode`, `max_freq` or `boundary_mode` |
| `passage_multi_witness_unavailable` | 503 | `witnesses` sent where multi-witness search is not available |
| `witnesses_require_passage_method` | 400 | `witnesses` with `method='chunk'` |
| `witnesses_and_text_conflict` | 400 | both `text` and `witnesses` sent |
| `witnesses_required` | 400 | `witnesses` sent but not one entry resolved to searchable text; the message names each failure and its reason |
| `too_many_witnesses` | 400 | more than `SEARCH_API_PASSAGE_MAX_WITNESSES` entries, or a list whose projected cost exceeds `SEARCH_API_PASSAGE_TIMEOUT` |
| `witness_too_long` | 400 | a pasted witness over 20,000 characters (a `raw_header` that resolves to a longer page is skipped and reported instead) |
| `sort_requires_multi_witness` | 400 | `sort` without `witnesses` |
| `background_job_required` | 400 | `search_mode="variants_extended"` sent to the synchronous `/api/search`; submit the same body to `POST /api/search/jobs` |
| `editions_unavailable` | 400 | `sources` `editions`, `editions_translations` or `translations`, or `GET /api/browse?version=`, where the server does not search the scholarly editions |
| `edition_not_found` | 404 | `GET /api/browse?version=` names no edition of that manuscript; take `version` and `sys_id` from the same result |
| `translations_unavailable` | 400 | `sources="translations"` where the server's editions index holds no translations |
| `catalog_unavailable` | 400 | `search_mode="catalog"` where the server does not serve the catalogue text search (`/api/capabilities` does not list it) |
| `responsa_unsupported_star` | 400 | a Responsa word made only of `*`, or a `*` word holding punctuation |
| `responsa_query_too_large` | 400 | a Responsa query over 5,000 terms after every step down, with too many words, or with a word over 120 characters |
| `invalid_cursor` | 400 | a `cursor` this server did not give, one changed in any way, or one past the deepest position (see [Paging](#paging)) |
| `cursor_mismatch` | 400 | a `cursor` sent with another search than the one it came from: only `limit` may change between pages |
| `cursor_expired` | 409 | the index or the data the search reads changed, or the server restarted, since the cursor was given; start the search again without a cursor |
| `paging_interrupted` | 503 + `Retry-After` | a later page's search came back without a complete, fixed order (cut off by time, the editions not searched, or the index changed while it ran); send the same request again |
| `research_jobs_busy` | 429 | background jobs: two jobs of this address are already running; nothing was started, send it again after `Retry-After` |
| `research_queue_full` | 503 | background jobs: 32 jobs are already running on the server; nothing was started, send it again after `Retry-After` |
| `job_not_found` | 404 | background jobs: no such job for this address, or it expired |
| `job_pending` | 409 | background jobs: the result was asked for before the job finished |
| `job_cancelled` | 409 | background jobs: the job was cancelled |
| `job_failed` | 409 | background jobs: the job failed without producing a response |
| `research_result_too_large` | 503 | background jobs: the result exceeded 16 MiB |

On `/api/search/jobs` a refused Responsa query (`responsa_unsupported_star`,
`responsa_query_too_large`) is the job's result. The manuscript-details route has its own codes: see
[Manuscript details](#manuscript-details).

## Warnings array

`warnings` is always present at the top level of a search, browse and parallels response, never
inside an item: a warning describes the request, the search or an enrichment source, not one
result.

**`warnings[]` holds both strings and objects.** Most entries are objects with a `code` key, but
`truncated_to_200`, `results_cut_off`, `editions_unavailable`, `editions_skipped`,
`translations_unavailable`, `paging_depth_reached` and `query_downgraded: <message>` are plain
strings. Check each entry's
type: `w["code"]` raises a `TypeError` on a string.

| Code | Endpoint | Shape | Meaning |
| ---- | -------- | ----- | ------- |
| `query_downgraded: <message>` | search | string | The Responsa cascade disabled one or more options (`variants`, `ja`, `flex_spacing`, `bidirectional`), or a note on how a query was searched; the request echo shows the same through `responsa_options_effective`. |
| `results_cut_off` | search, parallels | string | The result may be incomplete. On search: the engine reached its candidate limit (50,000 pages; Responsa 150,000), so `total` counts the matches among the candidates it read, or a background job reached the three-minute time limit. On parallels (both methods): a background job reached the time limit and returned the parallels it had found. Narrow the query or add filters for a complete result. |
| `editions_unavailable` | search | string | `sources="all"` where the server does not search the scholarly editions: the results are the automatic transcriptions'. |
| `editions_skipped` | search | string | The editions could not be searched this time (their worker failed or was busy): the results are the automatic transcriptions' alone. |
| `translations_unavailable` | search | string | `sources="editions_translations"` where the server's editions index holds no translations: the results are the editions' alone. |
| `paging_depth_reached` | search | string | This page reaches the deepest position a cursor reaches (`limits.search_max_depth`) and more results matched; there is no `next_cursor`. See [Paging](#paging). |
| `shelfmark_searched_as` | search (`shelfmark`) | object | The shelfmark as sent found nothing; these are the results for another spelling of it that the resolver answers exactly (see "Shelfmark search: another spelling"), only among the manuscripts the resolver names for it, within the filters. `query` stays as sent. `{"code": "shelfmark_searched_as", "searched_as": "L-G Bib. VI 26", "message": "..."}` |
| `page_not_identified` | browse | object | `version` without a page, for an edition whose page was not identified: the locator and image are the manuscript's first page. `{"code", "message"}` |
| `volume_ie_defaulted` | browse | object | The manuscript has several volumes and the request named none; the server picked the default. `{"code": "volume_ie_defaulted", "volume_ie": "..."}` |
| `enrichment_timeout` | browse | object | A PGP, FJMS or NLI lookup reached `SEARCH_API_BROWSE_TIMEOUT` (1 s); that `metadata.<source>` is `null`. `{"code", "source"}` |
| `enrichment_failed` | browse | object | A PGP, FJMS or NLI lookup failed; that `metadata.<source>` is `null`. Source `edition`: a `pgp` edition's document fragments could not be read, and `edition.fragments` is `null`. `{"code", "source"}` |
| `transcription_truncated` | browse | object | `text` was cut at `text_cap`; `text_truncated` is `true`. `{"code": "transcription_truncated", "message": "..."}` |
| `truncated_to_200` | parallels | string | More than 200 groups matched; the top 200 are returned. |
| `text_shorter_than_chunk_size` | parallels (`chunk`) | object | The text has fewer words than `chunk_size` and was searched as one chunk of all its words. `{"code": "text_shorter_than_chunk_size", "words": 3, "chunk_size": 5, "effective_chunk_size": 3}` |
| `text_too_short` | parallels (`chunk`) | object | Fewer than 2 words: nothing was searched, so `results[]` is empty because of the input, not because no parallels exist. `{"code": "text_too_short", "words": 1, "minimum": 2}` |
| `passage_text_lookup_failed` | parallels (`passage`) | object | One or more matched rows were dropped (in neither `results[]` nor `filtered[]`) because their display text could not be read. `{"code": "passage_text_lookup_failed", "count": N}` |
| `passage_results_truncated` | parallels (`passage`) | object | The candidate pool or the verification pass reached its budget, so the result is not exhaustive. `{"code": "passage_results_truncated", "candidates_truncated": bool, "verify_truncated": bool, "verified": N, "candidates": N}` |
| `duplicate_photography_demoted` | parallels (`passage`) | object | N rows were moved from `results[]` to `filtered[]` because they appear to photograph the same physical page as a higher-scoring row. `{"code": "duplicate_photography_demoted", "count": N}` |
| `witness_ref_unresolved` | parallels (`witnesses`) | object | Witnesses skipped because their `raw_header` did not resolve, or resolved to a page over the length cap; the others still ran. `{"code": "witness_ref_unresolved", "count": N, "witnesses": [{"id", "label", "reason"}]}`, `reason` one of `not_found`, `bad_ref`, `empty`, `too_long`. |
| `witness_duplicate_skipped` | parallels (`witnesses`) | object | Entries whose resolved text an earlier witness had already supplied (two `raw_header`s naming the same page, or a `text` identical to a resolved page) were skipped, so that they are not counted twice in `witness_count` and `fusion_score`. `{"code": "witness_duplicate_skipped", "count": N, "witnesses": [{"id", "label", "duplicate_of"}]}` |
| `sort_not_applied` | parallels (`witnesses`) | object | Fewer than two witnesses resolved, so nothing was fused and the array is ordered by score. `{"code": "sort_not_applied", "sort": "...", "requested": "...", "reason": "..."}`; `request.sort` still echoes what was asked for. |

## Rate limits and budgets

All limits are per client address. The server takes the address from the connection, or from
`X-Forwarded-For` only when the connection comes from a proxy it trusts; clients that share an
address (an institution behind one gateway, for example) share its limits.

**Per-minute buckets.** Each endpoint has its own bucket, and all five read the same ceiling,
`SEARCH_API_RATE_LIMIT` (default 120 requests a minute), over a sliding 60-second window. Filling
one bucket does not touch the others, so a client using all five endpoints has about five times the
allowance of one. Over the limit: 429 `rate_limited`, with `Retry-After` set to the seconds until
the oldest request in the window leaves it.

| Bucket | Endpoint |
| ------ | -------- |
| search | `POST /api/search` |
| browse | `GET /api/browse` |
| parallels | `POST /api/parallels` |
| capabilities | `GET /api/capabilities` |
| criteria | `GET /api/criteria` |

**Daily budget.** On top of the per-minute buckets, one trailing-24-hour budget per address is
shared by `/api/search`, `/api/browse` and `/api/parallels` (capabilities and criteria do not count):
`SEARCH_API_DAILY_LIMIT`, default 2,000 requests, `0` for none, reported as
`limits.daily_requests_per_address`. Over it, all three answer 429 `daily_limit_reached`, with
`Retry-After` set to the time until enough of the oldest counted requests leave the window for the
address to fall under the current limit (up to 86,400 seconds). The budget is checked after the
request's structure is validated and after the per-minute limit, and before the remaining checks
and the concurrency budgets. So a request refused at the per-minute limit, or for a malformed body
or parameters, spends nothing, but a request refused later still spends one: a 400 such as
`query_required`, a bad browse locator or empty parallels text, and a busy 503. The over-budget
attempt itself spends nothing. Each page of a search read with `cursor` is one request, also when
it is answered from the server's cache. A client that needs more than this in a day should talk to
the project rather than retry.

**Concurrency budgets.** Three bounded budgets limit how many searches run at once, across all
clients. When one is full, a new request fails at once with a 503 and `Retry-After: 5` instead of
waiting:

| Budget | Requests | Variable (default) | When full |
| ------ | -------- | ------------------ | --------- |
| interactive | `/api/search` with `exact`, `title`, `shelfmark`, `responsa`, `catalog` | `SEARCH_API_INTERACTIVE_CONCURRENCY` (2) | `search_busy` |
| heavy | `/api/search` with `variants`, `fuzzy`; `/api/parallels` with `method='chunk'` | `SEARCH_API_HEAVY_CONCURRENCY` (2) | `heavy_search_busy` |
| passage | `/api/parallels` with `method='passage'` | `SEARCH_API_PASSAGE_CONCURRENCY` (4) | `passage_search_busy` |

The budgets never share slots. A slot is held until the search really finishes, even after the
request has timed out with a 504, so retrying a timed-out heavy request at once may meet a busy
503. Background jobs are not gated by these budgets; they have their own limits (see
[Background jobs](#background-jobs)).

**Access modes.** `SEARCH_API_MODE` opens or closes all five endpoints and the background-job
routes at once:

- `open` (default): everyone may call them.
- `localhost-only`: callers other than the server itself get 403 `localhost_only`.
- `disabled`: everyone gets 503 `disabled`.

## Timeouts and the edge proxy

Each synchronous request has a ceiling. Past it, the answer is 504 `core_timeout`, whose message
names the ceiling and the mode:

| Request | Ceiling (default) | Variable |
| ------- | ----------------- | -------- |
| `/api/search` with `exact`, `title`, `shelfmark`, `responsa`, `catalog` | 30 s | `SEARCH_API_CORE_TIMEOUT` |
| `/api/search` with `variants` | 60 s | `SEARCH_API_VARIANTS_TIMEOUT` |
| `/api/search` with `fuzzy` | 110 s | `SEARCH_API_FUZZY_TIMEOUT` |
| `/api/parallels` with `method='chunk'` | 110 s | `SEARCH_API_PARALLELS_TIMEOUT` |
| `/api/parallels` with `method='passage'` | 30 s | `SEARCH_API_PASSAGE_TIMEOUT` |
| `/api/browse`, the page fetch | 2 s (45 s while the server warms up) | `SEARCH_API_BROWSE_CORE_TIMEOUT`, `SEARCH_API_BROWSE_CORE_WARMUP_TIMEOUT` |
| `/api/browse`, each enrichment source | 1 s (a warning, not an error) | `SEARCH_API_BROWSE_TIMEOUT` |

`GET /api/capabilities` reports the current values under `timeouts`. Use a background job for a
search that may run longer.

The public deployment at genizahsearch.com sits behind an edge proxy that gives up on a request
after roughly 100 to 125 seconds, whatever the server's own ceiling. The `fuzzy` and chunk-parallels
ceilings are 110 s so that a slow request gets the API's own JSON `core_timeout` 504 rather than
the proxy's error. A client should wait longer than 110 s before giving up on a request.

**A 5xx from the public deployment may not be JSON.** A timeout absorbed by the edge proxy arrives
as a plain-text body (for example `error code: 504`), not as the `{"error": {...}}` envelope.
Branch on the HTTP status first, and parse the envelope only if the body parses as JSON.

## Configuration (environment variables)

For anyone running their own server. Most variables are read again on every request, so a change
needs no restart; the notes mark the ones read at startup. A switch that turns a feature on is
necessary but not sufficient: the feature is served only when its data is present and loads.

| Var | Default | Notes |
| --- | ------- | ----- |
| `SEARCH_API_MODE` | `open` | `open`, `localhost-only` or `disabled`; applies to all five endpoints and the background-job routes. |
| `SEARCH_API_RATE_LIMIT` | `120` | Requests a minute per address, for each endpoint's bucket separately. |
| `SEARCH_API_DAILY_LIMIT` | `2000` | Requests per address in a trailing 24 hours across search, browse and parallels; `0` turns the budget off. |
| `SEARCH_API_CORE_TIMEOUT` | `30.0` | Ceiling of `/api/search` with `exact`, `title`, `shelfmark`, `responsa` and `catalog`, in seconds. |
| `SEARCH_API_VARIANTS_TIMEOUT` | `60.0` | Ceiling of `/api/search` with `variants`. |
| `SEARCH_API_FUZZY_TIMEOUT` | `110.0` | Ceiling of `/api/search` with `fuzzy`. Kept below the public deployment's edge-proxy limit; a server behind no such proxy may raise it. |
| `SEARCH_API_PARALLELS_TIMEOUT` | `110.0` | Ceiling of `/api/parallels` with `method='chunk'`. Kept below the edge-proxy limit, as above. |
| `SEARCH_API_PASSAGE_TIMEOUT` | `30.0` | Ceiling of `/api/parallels` with `method='passage'`, its own. |
| `SEARCH_API_BROWSE_TIMEOUT` | `1.0` | Timeout of each `/api/browse` enrichment source (PGP, FJMS, NLI); reaching it gives an `enrichment_timeout` warning. |
| `SEARCH_API_BROWSE_CORE_TIMEOUT` | `2.0` | Timeout of the `/api/browse` page fetch; reaching it is 504 `core_timeout`. |
| `SEARCH_API_BROWSE_CORE_WARMUP_TIMEOUT` | `45.0` | Timeout of the page fetch while a freshly started server is still loading its page map. |
| `SEARCH_API_INTERACTIVE_CONCURRENCY` | `2` | Synchronous `exact`, `title`, `shelfmark`, `responsa` and `catalog` searches at once; beyond it, 503 `search_busy`. A new value applies once no request holds a slot. |
| `SEARCH_API_HEAVY_CONCURRENCY` | `2` | `variants`, `fuzzy` and chunk-parallels requests at once; beyond it, 503 `heavy_search_busy`. A new value applies once no request holds a slot. |
| `SEARCH_API_PASSAGE_CONCURRENCY` | `4` | `method='passage'` requests at once, in their own thread pool; beyond it, 503 `passage_search_busy`. A new value applies once no request holds a slot. |
| `SEARCH_API_PASSAGE_MAX_WITNESSES` | `25` | Most `witnesses` entries per request. A list the passage ceiling cannot afford is refused anyway (`too_many_witnesses`). |
| `SEARCH_API_FUZZY_MAX_LIMIT` | `500` | Largest `limit` for `fuzzy`, bounded to `1..2000`. Other modes keep 100. |
| `SEARCH_API_MAX_DEPTH` | `1000` | The deepest position a search's `cursor` reaches, bounded to `1..10000`; never below a mode's own largest `limit`. |
| `SEARCH_API_CACHE_TTL` | `300` | Seconds the server keeps a complete search's results for repeated requests and later pages; `0` turns the cache off. |
| `SEARCH_API_CACHE_MAX_BYTES` | `67108864` | Bytes of serialized results the cache holds (64 MB); the least recently used search goes first, and a search over an eighth of it is not kept. |
| `SEARCH_API_CACHE_MAX_ENTRIES` | `512` | Searches the cache holds. |
| `SEARCH_API_BROWSE_TEXT_CAP` | `4000` | Default `text_cap` of `/api/browse`, bounded to `100..10000`. |
| `SEARCH_API_POSTHOG_SAMPLE_N` | `1` | Record every Nth request in the server's usage analytics. |
| `POSTHOG_IP_SALT` | generated | Salt for hashing client addresses in the usage analytics; set it so the hashes survive restarts. Read once at startup. |
| `MANUSCRIPT_DETAILS_DAILY_LIMIT` | `2000` | The manuscript-details route's own daily budget per address. |
| `PASSAGE_PARALLELS_ENABLED` | `false` | Serves `method='passage'` (with a loaded passage index). Read once at startup: a change needs a restart. |
| `PASSAGE_MULTI_WITNESS_ENABLED` | `false` | Serves multi-witness search (with `method='passage'` available). Read once at startup: a change needs a restart. |
| `EDITIONS_SEARCH_ENABLED` | `false` | The scholarly editions in the text search: the API reads them only when this is on for everyone and the editions index is ready. Turning it off applies at once; turning it on needs a restart, because the index is opened at startup only while the switch is not off. |
| `CATALOG_TEXT_SEARCH_ENABLED` | `true` | Serves `search_mode="catalog"` (with the catalogue text data present). Only `0`, `false`, `no` or `off` turn it off. Turning it off applies at once; turning it back on needs a restart, because the data is opened at startup only while the switch is on. |
| `MCP_ENABLED` | `false` | Serves the MCP server at `POST /mcp`. Read once at startup: a change needs a restart. |

The research skill reads two variables of its own: `GENIZAH_API_BASE` (default
`https://genizahsearch.com`), the base URL of every call, which wins over the scripts' `--base-url`
option; and `GENIZAH_SKILL_REQ_PER_MIN` (default `96`), the skill's own per-bucket throttle, below
the server's 120. The full server reference is [docs/guides/ENV_VARS.md](guides/ENV_VARS.md); the
skill's is [skills/cairo-genizah-research/SKILL.md](../skills/cairo-genizah-research/SKILL.md).

## Usage events

The server records one `search_api_request` event per call to `/api/search`, `/api/browse`,
`/api/parallels`, `GET /api/chatgpt/manuscript-details` (endpoint `manuscript_details`) and the
plain `/manuscript` pages, and one `mcp_tool_call` event per MCP tool call. Refused calls are
recorded too: a 429 from a rate limit or a daily budget carries its `error_code`
(`rate_limited`, `daily_limit_reached`). An event holds the endpoint, the status, the error code,
a latency bucket, `channel` (`api`, `chatgpt`, `mcp`, with `_job` for a background job; `page`
for the plain pages), a hash of the client address, and `ua_family`. It never holds the query,
the results, the address itself or the User-Agent itself.

`ua_family` is a coarse class of the caller's User-Agent, so that scripts, AI clients and the
research skill can be counted apart: `genizah-skill`, `claude-code`, `claude-user`, `openai-mcp`,
`codex`, `chatgpt-user`, `google-agent`, `python-requests`, `curl`, `headless`, `browser`, or
`other`. The first match wins, in that order (`web/api_hardening.py::ua_family`). A call through
the MCP server is classed by the MCP client's own User-Agent, also in the events of the routes it
calls. The research skill sends `genizah-research-skill/<version>` on every request
(`skills/cairo-genizah-research/scripts/_config.py`). A `/api/search` event also says whether the
answer came from the result cache (`cache_hit`; see [Paging](#paging)). `SEARCH_API_POSTHOG_SAMPLE_N`
above 1 records every Nth event only.

## Limitations

- No authentication and no API keys: access is anonymous and limited per client address.
- Read-only: no endpoint writes anything.
- Not the website's full page: only the fields described here are exposed (no corrections,
  comments, lists or puzzles).
- Not a bulk-export interface: the daily budgets bound what one address can take. For full-corpus
  work, use the [website](https://genizahsearch.com) or contact the project for the underlying
  transcription dataset (see [Attribution & Citation](#attribution--citation)).
- `search_mode="shelfmark"` is not an exact lookup; compare each result's `shelfmark` with the one
  you want, or use `GET /manuscript?shelfmark=`.
- Image addresses are not checked; a library's image service may fail or time out.
- `method='passage'` on a short single text (about 50 to 100 characters) can exceed its 30 s
  ceiling and return 504 `core_timeout`.
- A multi-witness search's time varies: an identical request can succeed once and time out on the
  next try. Do not assume a request that succeeded once will cost the same again.

## Manuscript details

`GET /api/chatgpt/manuscript-details` returns a manuscript's local catalogue, bibliography and
source-credit records. Despite its URL prefix, any script or HTTP client can use it, without a
ChatGPT account or an API key. It is described in the
[Actions schema](https://genizahsearch.com/api/chatgpt/openapi.json), not in the main
`/api/openapi.json`. A deployment without it answers 404; do not substitute a guessed endpoint.

**Limits.** 30 requests a minute by default (a deployment that sets `SEARCH_API_RATE_LIMIT` applies
that value here too), and 2,000 requests per address in a trailing 24 hours
(`MANUSCRIPT_DETAILS_DAILY_LIMIT`). This daily budget is separate from the search, browse and
parallels budget. It counts every details page, later pages of one section included, and the calls
made through the MCP server's `get_manuscript_details`. Over it, the route answers 429
`daily_limit_reached` with `Retry-After`. Bulk downloading is not permitted; for full-corpus
research access see the support page.

### Parameters and sections

| Parameter | Meaning |
| --- | --- |
| `sys_id` | Required manuscript ID copied from search/browse, not a shelfmark. |
| `section` | Required value from the table below. Request only relevant sections. |
| `offset` | Nonnegative record offset; default 0. Continue with returned `next_offset`. |
| `snapshot` | Omit initially; required on later pages. Copy it unchanged. |

Any other parameter is 400 `invalid_request`.

| Section | Records and provenance |
| --- | --- |
| `fjms_catalog` | Catalog records and their structured detail, with `category`, `data`, and catalog-record identifiers where available. Categories include records, running titles, sizes, fields, free descriptions, full texts, textual frames and mentions. Preserve `source_name` and record associations. |
| `fjms_bibliography` | Publication titles, authors, year, volume, page references, mention type, edition/translation indicators and notes where provided. |
| `fjms_catalog_refs` | Catalog references supplied by FJMS; preserve source and entry identifiers. |
| `nli_catalog` | Locally cached MARC title, notes, people, date, subjects, physical description, attribution and link fields. Each record has `field` and `value`. |
| `nli_bibliography` | Raw MARC bibliography strings under `citation`, preserved without speculative parsing. |
| `pgp_sources` | Edition/translation source credits, including scholar, document ID, relation and page scope when available. No edition text. |
| `fgp_sources` | FGP source credits, including bilingual team credits and folio scope when available. No edition text; respects the FGP availability flag. |

```bash
curl -sG https://genizahsearch.com/api/chatgpt/manuscript-details \
  --data-urlencode 'sys_id=990051245800205171' \
  --data-urlencode 'section=fjms_bibliography'
# For another page, add the actual returned continuation values:
# --data-urlencode 'offset=NEXT_OFFSET' --data-urlencode 'snapshot=RETURNED_SNAPSHOT'
```

### Response and continuation

This endpoint has its own envelope: `sys_id`, `section`, `provider`, `availability`,
`generated_at`, `snapshot`, `offset`, `returned`, `available`, `next_offset`, `records[]` and
`warnings[]`. It does not carry the main API's `schema_version`, `results`, `count` or `total`.
Record fields vary by source; keep fields you do not recognise rather than discarding citation
details.

`available` counts the locally saved records of this section, not all publications.
`availability` is `local_records`, `local_cache`, `unavailable` or `not_cached`. Missing local data
never establishes that no catalogue record or publication exists. Some source lookups can also
return no records when they fail internally; the `local_source_coverage` warning, present on every
page, says so. NLI reads the website's existing MARC cache only; this route does not fetch missing
NLI data from the network.

Continue in order with the same `sys_id`, `section` and `snapshot` and the returned `next_offset`;
`null` ends the section. A page holds at most ten records and 70 KB of encoded record data; a large
record shortens the page rather than being cut. Do not combine different snapshots, and do not
treat a bibliography mention as proof that the particular passage was edited or discussed.

Snapshots expire within ten minutes and may be evicted earlier. The server's cache holds at most
32 sections or 8 MiB, and a section is capped at 1 MiB. Two lookups run at once; requests for the
same section share the work. A ten-second wait does not cancel the lookup or free its slot early.
The access mode applies as on the other endpoints. No corpus search or remote source fetch is
started.

### Errors

| HTTP / code | Client handling |
| --- | --- |
| 400 `invalid_request`, `invalid_offset` | Correct parameters; do not guess successive values. |
| 409 `details_expired` | Restart the section at offset 0 without a snapshot; discard the old continuation. |
| 429 `rate_limited`, `daily_limit_reached` | Honor `Retry-After`; retrieve sequentially. |
| 503 `details_pending` | Lookup still running. Honor `Retry-After` and retry the same request; it shares existing work. |
| 503 `details_busy` | Concurrency is full. Honor `Retry-After` before trying again. |
| 503 `details_too_large` | Record or section exceeds the allowance. Use the website; repeated requests do not help. |
| 503 `details_unavailable` | Lookup failed. Report failure, not an empty bibliography. |

Access-mode errors and non-JSON proxy errors remain possible. Keep the HTTP status and
`Retry-After` even when no JSON error envelope is available.

## MCP server

`POST https://genizahsearch.com/mcp` is a public, authless [Model Context Protocol](https://modelcontextprotocol.io)
server for ChatGPT (as a plugin), Claude (as a connector), Gemini and other MCP clients. It is a thin
adapter over the `/api/chatgpt` facade: the same handlers, limits and research jobs, called
in-process as the visitor who made the call. It is served where `MCP_ENABLED` is on.

- **Transport:** Streamable HTTP, stateless, JSON responses; protocol versions 2024-11-05 to
  2025-11-25 (with the initialize handshake) and 2026-07-28. `GET` and `DELETE /mcp` answer 405
  with `Allow: POST`; the `GET` answer's `detail` says to POST from an MCP client and links this
  section. `/mcp/` redirects to `/mcp` (307) after the Host/Origin check. No sessions, no
  subscriptions, no cookies.
- **Requests:** at most 64 KiB; a string `id` of at most 128 characters; method and tool names of at
  most 64; an argument a tool does not declare is refused (`unknown_argument`) rather than dropped;
  integer arguments are strict (`true` or `"5"` is refused).
- **Replies:** at most 100,000 bytes, measured as the negotiated protocol serializes them (the
  2026-07-28 serializer escapes non-ASCII characters, which roughly triples Hebrew), so MCP result
  pages hold fewer candidates than the GPT's. A larger reply becomes `mcp_response_too_large`, never
  a truncation.

| Tool | Facade route | Annotations |
| --- | --- | --- |
| `get_capabilities` | `GET /api/chatgpt/capabilities` | read-only |
| `list_manuscript_features` | `GET /api/chatgpt/criteria` (`GET /api/criteria` above) | read-only |
| `search_manuscripts` | `POST /api/chatgpt/search/jobs`, then polls | starts a job (`readOnlyHint=false`, not idempotent) |
| `find_passage_parallels` | `POST /api/chatgpt/parallels/jobs` (`method=passage` fixed), then polls | starts a job |
| `find_chunk_parallels` | `POST /api/chatgpt/parallels/jobs` (`method=chunk` fixed; `chunk_size`, `mode`), then polls | starts a job; one at a time for all callers (`research_jobs_busy`, `Retry-After: 30`) |
| `get_research_job` | `GET /api/chatgpt/jobs/{job_id}` | read-only |
| `browse_manuscript_page` | `GET /api/chatgpt/browse`, plus `how_to_cite` | read-only |
| `get_manuscript_details` | `GET /api/chatgpt/manuscript-details` | builds a snapshot (`readOnlyHint=false`, idempotent) |

`search_manuscripts` takes `cursor` as `/api/search` does: a job saves up to `limit` candidates (100,
`fuzzy` 500) and `get_research_job` pages through them ten at a time; when the last page has
`next_page` null and `next_cursor` set, more results exist, and the same search with
`cursor=next_cursor` reads them (see [Paging](#paging)).

The three job tools wait inside the call for up to three facade polls; they return page 0 if the job
finishes, or `job_id` with `next_action: get_research_job` if not. A submission refused as busy
(`research_queue_full`, `research_jobs_busy`, `chatgpt_storage_limit`) started nothing, so the tool
sends it again after its `Retry-After`, within 15 seconds in all; a refusal that lasts longer (the
chunk search's 30 seconds) reaches the model with `retry_after_seconds`. `how_to_cite` gives the page
citation in English and Hebrew, crediting whoever made the text served (`text_source`): the PGP
edition, the scholarly edition or translation read by its `version` (a translation credits its
translator), MiDRASH for the automatic transcription, or nobody when no text was served. For a join,
`how_to_cite.scope` names the document whose text was served.

**Errors** come in three kinds:

1. **Tool errors** -- a tool result with `isError: true` and one JSON text block
   `{"error": {"code", "message", "http_status", "retry_after_seconds"?, "job_id"?}}`, carrying the
   facade's own code and message. `adapter_exception` (status 500) means the tool failed inside the
   server. A result too large for the bound is `{"error": {"code": "mcp_response_too_large",
   "message", "response_bytes", "limit_bytes"}}`, with no `http_status`.
2. **Argument errors** -- an invalid argument value comes back from the SDK as a tool result with
   `isError: true` and plain text naming the argument.
3. **Refused requests** -- HTTP 400 or 413 with a JSON-RPC error `{"code": -32600, "message":
   "Request refused: <reason>."}`, where reason is `request_too_large`, `request_id_too_long`,
   `method_too_long`, `tool_name_too_long` or `unknown_argument`; and a reply the server would have
   sent over the bound becomes a JSON-RPC error `-32603` "Reply refused: mcp_response_too_large".

**Telemetry** (best-effort; sampled when `SEARCH_API_POSTHOG_SAMPLE_N` > 1): facade events carry
`channel: mcp` / `mcp_job`; a tool call adds one `mcp_tool_call` event (tool, status, error code,
latency bucket, negotiated protocol version, the client's self-reported name when it sends one,
`ua_family`, hashed IP; never arguments or results). See [Usage events](#usage-events).

Publisher pages for the listings: [terms](https://genizahsearch.com/terms),
[support](https://genizahsearch.com/support), [privacy](https://genizahsearch.com/ai/privacy).

## See also

- [skills/cairo-genizah-research/references/api_contract.md](../skills/cairo-genizah-research/references/api_contract.md) — the response shapes the research skill relies on.
- [docs/guides/ENV_VARS.md](guides/ENV_VARS.md) — every server-side environment variable.
- [web/search_api.py](../web/search_api.py) — the route handlers and request models.
- [shared/api_errors.py](../shared/api_errors.py) — the `ERROR_CODES` and `WARNING_CODES` sets.
- [shared/search_serializer.py](../shared/search_serializer.py) — the code that builds every response envelope.

---

## Changelog

Newest first. Every change is additive unless marked **Changed** or **Fixed**.

### 2026-12-06

- `/api/search` reads past its first page: every response has `next_cursor`, and the same request
  with `cursor` set to it returns the next results, to `SEARCH_API_MAX_DEPTH` (default 1,000).
  `request.offset` gives a page's position. New error codes `invalid_cursor`, `cursor_mismatch`,
  `cursor_expired` (409) and `paging_interrupted` (503); new warning `paging_depth_reached`; new
  capabilities `limits.search_max_depth` and `limits.search_cache_ttl_seconds`. The MCP tool
  `search_manuscripts` takes `cursor`. See [Paging](#paging).
- The server keeps a search's complete results for a few minutes (`SEARCH_API_CACHE_TTL`): a
  repeated request or the next page is answered without searching again. Each still counts
  against the limits.
- **Fixed** (documentation): `score` was described as the order of the results. It is not with the
  scholarly editions (rank fusion of two indexes), for matches read across a page break, for
  all-star Responsa queries, or for `title`, `shelfmark` and `catalog`; see
  [Order and `score`](#order-and-score). The ranking itself is unchanged.

### 2026-11-30

- More guessed addresses redirect (307, `Cache-Control: no-store`) to the real ones: the
  documentation's (see the top of this reference); a shelfmark in the record page's path,
  `/manuscript/<shelfmark>`, to `/manuscript?shelfmark=<shelfmark>`; `/manuscripts` and
  `/manuscripts/<x>` to the record page; `/api/manuscript/<sys_id>`,
  `/api/manuscripts/<sys_id>` and `/api/chatgpt/manuscript/<sys_id>` to
  `/api/browse?sys_id=<sys_id>`; `/api/chatgpt/manuscript-details/<sys_id>?section=<section>`
  to the details' query form. Under `/api`, such an address with no system number, or the
  details with no section, is 404 with a `detail` that says what to send.

### 2026-11-29 (v11.5.0)

- Translations in the text search: `sources` takes `editions_translations` and `translations`, and
  `all` (the default where the editions are searched) reads the translations too. Every `edition`
  record adds `relation` and `language`; item `sources` and browse `text_source` add
  `fgp_translation` and `pgp_translation`; `GET /api/browse?version=` reads a translation. New
  error and warning `translations_unavailable`.
- **Fixed:** `/api/browse` `metadata.pgp.languages_primary` and `languages_secondary` are lists of
  language names (`["Hebrew", "Judaeo-Arabic"]`); they were lists of single characters.
- `/api/browse`: `metadata.pgp.fragments`, the PGP document's fragments (more than one is a join);
  a `pgp` edition read by `version` has `edition.fragments`.
- A `shelfmark` search that finds nothing is retried with the catalogue's spelling of a Bodleian
  shelfmark cited with the library's name or a folio (`Bodl. MS Heb. e. 25, fol. 5` as
  `MS heb. e.25/5`), with the `shelfmark_searched_as` warning.
- This reference now says what a Shelfmark search matches ("Shelfmark search: what it matches").
- MCP: `search_manuscripts` takes the translation choices; `browse_manuscript_page` reads a
  translation by its `version`, and `how_to_cite` credits its translator and names a join's
  document in `how_to_cite.scope`.

### 2026-11-28

- **Changed:** `image_url` and `image.url` name the page's image in its own volume, and are `null`
  where no image route answers (Oxford, Mosseri, Lehmann, Geneva, an unknown volume). They named
  volume 1's image for a page in a later volume, and sent Manchester and Mosseri to the NLI route.

### 2026-11-27

- The manuscript-details route has its own daily budget per address
  (`MANUSCRIPT_DETAILS_DAILY_LIMIT`, default 2,000): 429 `daily_limit_reached`.

### 2026-11

- `search_mode: "catalog"`, the catalogue text search, with `near_spellings` and
  `include_translations`; `title` takes `near_spellings`. New error `catalog_unavailable`.
- Scholarly editions: `sources` (`all`, `editions`, `automatic`); one result per page, with
  `sources`, `page_identified`, `edition` and `members`; `request.sources` and
  `sources_effective`; `GET /api/browse?version=` with `text_source` `fgp_edition` /
  `pgp_edition`. New errors `editions_unavailable` and `edition_not_found`; new warnings
  `editions_unavailable`, `editions_skipped` and `page_not_identified`.
- Manuscript features: `filters.criteria` on `/api/search` and `/api/parallels` (and their
  background jobs), and `GET /api/criteria`, which `/api/capabilities` lists in `endpoints` and
  `limits.criteria_requests_per_minute`. **Changed:** `date_from` / `date_to` match a catalogue
  record whose copy-date span overlaps the range (they matched the start year only), and sending
  them or `materials` together with `criteria.period` / `criteria.material` is 400
  `invalid_combination`. The `materials` values are the catalogue's (`Paper`, `Vellum`, ...); a
  wrong one was always a 400.
- A `shelfmark` search that finds nothing is retried with the catalogue's spelling of a loosely
  written Lewis-Gibson shelfmark (`L-G Bible 6.26` as `L-G Bib. VI 26`), or without a library's
  name in front, with the new `shelfmark_searched_as` warning.
- `GET /api/browse` with nothing naming a page opens page 1 (it was 400 `invalid_request`); `page`
  is read as `p_num`. A shelfmark sent as `shelfmark=` or as a `sys_id` that is not all digits is
  400 `invalid_request`, and the message gives the way to look it up (such a `sys_id` with a page
  locator used to be looked up as given). `GET /api/search` (405) says to POST and where the
  documentation is; `/openapi.json`, `/docs` and `/api/` redirect to the documentation.
- **Changed:** a parallel found only in a manuscript's or codicological part's text read whole,
  across a page break for example, is the page its match starts on. Its `uid` was a `sys:` or
  `part:` id, which `/api/browse` refused. The same holds on `/api/search`.
- `/api/search` builds only the `limit` results it returns and counts the rest, so searches for
  common words are faster; the response is unchanged.

### 2026-11-03

- A daily budget per address across `/api/search`, `/api/browse` and `/api/parallels`
  (`SEARCH_API_DAILY_LIMIT`, default 2,000): 429 `daily_limit_reached`, reported as
  `limits.daily_requests_per_address`.
- An interactive concurrency budget for synchronous `exact`, `title`, `shelfmark` and `responsa`
  searches (`SEARCH_API_INTERACTIVE_CONCURRENCY`, default 2): 503 `search_busy`, reported as
  `limits.interactive_concurrency`.

### 2026-10

- 2026-10-22: in Responsa, a `*` stands for any letters inside one word wherever it is typed (at
  the end of a word it stood for the grammatical suffixes, at the start for the prefixes). A query
  still over 5,000 terms after every step down is 400 `responsa_query_too_large`; it was a 500.
- 2026-10-21: **Changed:** `exact` matches whole words, as the website's Exact does: a word inside
  a longer one (a prefixed or suffixed form) is no longer matched, and a phrase that crosses a page
  break is found. The request and response shapes are unchanged. Chunk parallels' `exact` is
  unchanged.
- 2026-10-21: Responsa plain words are whole words at the start and end of a query too; a negated
  word is looked for on the matched page only; `#word#` searches the prefixes and suffixes together.
  A word made only of `*`, or a `*` word with punctuation, is 400 `responsa_unsupported_star`.
- 2026-10-12: `gap` is at most 10 in every mode but `responsa` (400 `invalid_combination`).
- 2026-10-11: `search_mode: "variants_extended"`, background jobs only (synchronously, 400
  `background_job_required`). `/api/capabilities` adds `background_job_modes` and
  `parallels.chunk_modes`. MCP: a new tool, `find_chunk_parallels`.
- 2026-10-10: the MCP server at `POST /mcp`.
- 2026-10-06: the warning `results_cut_off` on `/api/search`; on `/api/parallels` from 2026-10-07.
- Background jobs: `POST /api/search/jobs` and `POST /api/parallels/jobs`.
- `fuzzy` also finds prefixed forms (it found the exact word form only).

### 2026-09-08

- `GET /api/capabilities`: which optional features are live, with the current limits and timeouts.
- **Changed:** `SEARCH_API_FUZZY_TIMEOUT` and `SEARCH_API_PARALLELS_TIMEOUT` were lowered from 300 s
  to 110 s, below the public deployment's edge-proxy limit, so that a slow request gets the JSON
  `core_timeout` 504 instead of the proxy's non-JSON error. The code, envelope and request shape
  are unchanged.
- This reference was checked against real responses and corrected; no behaviour changed. A client
  written from an earlier copy should note that a search or parallels `locator` has exactly three
  keys and a string `p_num`; that `library` is an object; that search and parallels items have no
  `metadata`, `aggregate_score` or `chunk_count`; and that `warnings[]` mixes strings and objects.

### Before 2026-09

- 2026-08-24: `max_freq` below 1 is 400 `invalid_request` (it returned an empty result silently).
- `/api/parallels`: `method` (`chunk`, and `passage` in beta), multi-witness `witnesses[]` and
  `sort`.
- `filters.library` with `library_filter_mode` (`include`, `exclude`), on `/api/search` and
  `/api/parallels`.
- 2026-06: `search_mode: "fuzzy"`. `SEARCH_API_RATE_LIMIT` defaults to 120 a minute (it was 30).
- **Changed:** a non-fuzzy `limit` of 101 to 2,000 is 400 `limit_too_high` (it was
  `invalid_request`).
- v7.11: `is_synthetic` on every search and parallels item and on `/api/browse`.

### v7.10 (2026-05-05) — initial public release

- `/api/search`, `/api/browse` and `/api/parallels` as a public API, with the stability commitment
  above; OpenAPI at `/api/openapi.json` and Swagger UI at `/api/docs`.
