# GenizahSearch custom GPT (ChatGPT Actions)

Researchers open a shared custom GPT and ask questions. They need no Python,
local corpus, GenizahSearch API key, or software installation. GPT access and
sharing depend on their ChatGPT account and workspace policies; test the actual
target account before announcing availability.

## Status

OpenAI retires custom GPTs on 2026-12-11. The MCP server in `integrations/mcp/`
replaces this GPT, for ChatGPT, Claude and Gemini alike.

The facade (schema version 0.4.0) runs each search once as a background job and
pages its saved results: later pages read prebuilt response bytes, without
reloading an index, invoking a search worker, or browsing manuscript pages.

Validation: targeted adapter and job-lifecycle tests cover limits, polling across
IP changes, failure preservation, expiry, cancellation, and shutdown. `validate.py`
checks the OpenAPI schema, request combinations, and the seven captured response
contracts; the captured passage and multi-witness responses compact to 29,113 and
27,516 UTF-8 bytes respectively. These are local checks against captured live
responses, not tests of a deployed facade or GPT.

The public API supports search, browse, passage, and multiple witnesses, but a
single passage response measured 241,654 characters (2026-09-14), over ChatGPT
Actions' 100,000-character ceiling. Importing the general API schema directly
would not fix that, so a small API facade bounds responses without cutting
quotations or hiding truncation.

## The API facade

The facade is these files, deployed together:

- `web/chatgpt_api.py`
- `web/chatgpt_jobs.py` (uses `web/research_api.py`'s APIJob)
- `web/chatgpt_pagination.py`
- `web/chatgpt_details.py` and `shared/manuscript_details.py`
- Its registration and shutdown lines in `web/main.py`, immediately after
  `init_search_api(app_override=_search_helper_app, path_prefix="")`.
- `integrations/chatgpt/openapi.json`
- `integrations/chatgpt/privacy.html`

After deployment the schema URL is
`https://genizahsearch.com/api/chatgpt/openapi.json`. Under `/api/chatgpt`, it points
to `/capabilities`, `/browse`, `/search/jobs`, `/parallels/jobs`, and `/jobs/{job_id}`.
No API credentials or OpenAI API key are used by the facade.
The public API's hardened handlers still enforce mode gates, rate limiting, validation,
and concurrency limits; the facade does not change the public endpoints' contracts.

Search/parallels submission returns 202 and a private job ID immediately. Each
poll waits at most ten seconds, returning 202 while pending or the bounded result
and original HTTP status when finished. The same original handler runs with the
research_job cancellation/progress context, avoiding synchronous API deadlines.
The job allowance is ten minutes including worker startup and queue time. Expiry
or shutdown signals cancellation to the isolated worker; it does not recycle a
worker as soon as a polling request disconnects. The synchronous facade routes
remain available for compatibility, with the synchronous API deadlines.
Completed jobs return at most ten candidates and 80,000 UTF-8 bytes per page.
Oversized rows shrink the page without discarding candidates. Use the same job ID
and returned `pagination.next_page` to continue; null ends that collection. Main
results and demoted/filtered results have independent page sequences, selected
with `collection=results|filtered`. `pagination.available` counts saved candidates
in that collection. `total` and `request` retain upstream meanings; `count` counts
main results on the current page (zero on filtered pages). Three complete matching
spans per candidate are shown; `matches_available` records additional spans.
Byte/storage overflow returns an error rather than silent loss of later candidates.
The synchronous routes return a five-result preview.

Background searches save up to 100 candidates by default for non-fuzzy modes and
500 for fuzzy; a smaller explicit limit is respected. These are retrieval caps,
not page sizes or guarantees of exhaustive corpus coverage. Existing engine caps
and truncation warnings still apply. Passage input remains limited to 5000
characters per witness and three witnesses. The server validates these bounds.

ChatGPT jobs are separate from the general API's IP-bound jobs. An opaque,
unguessable 256-bit job ID authorizes retrieval across different egress IPs.
Treat it as a private bearer token: do not publish IDs, cite them, or send them to
web search. There is no listing endpoint. Admission is capped at two running jobs
per resolved client IP and 32 running jobs per process; finished jobs do not count,
and every busy refusal carries Retry-After. Completed results expire after ten
minutes, or sooner, oldest first, once 512 are kept or their pages fill the storage;
memory is reclaimed on later job requests or shutdown. Storage is capped at 8 MiB
per job and 64 MiB across jobs. Admission reserves the full per-job allowance
before starting work, and rejects new searches only when running searches hold it.
Raw result input is capped at 16 MiB before parsing. Pages are serialized once
off the event loop; later reads serve their cached bytes. A job permits 60 reads
per minute and one outstanding pending poll; 429 includes Retry-After. These
limits apply across IP changes using that job ID. A result released early to make
room can go between two of its pages: the next page is then 404 job_not_found, and
the client runs the search again. The existing API mode gate still applies to
polling.
Restart loses jobs; deployment assumes one web process (multiple processes would
require shared storage or sticky routing). The general API's research jobs keep
their own IP ownership rules.

## Create the GPT (once)

1. Open [the GPT editor](https://chatgpt.com/gpts/editor) in your signed-in account.
2. Set name **GenizahSearch**.
3. Description: **Find Cairo Genizah manuscripts, read source evidence, and
   compare Hebrew and Judeo-Arabic passages with links to the manuscripts.**
4. Paste the contents of `instructions.md` into Instructions.
5. Add an Action. Authentication: **None**. Paste `openapi.json`, or import the
   schema URL above after deployment. Do not upload the schema as a knowledge file.
6. Verify six actions appear: `getGenizahCapabilities`, `searchManuscripts`,
   `browseManuscriptPage`, `findPassageParallels`, `getResearchJob`, `getManuscriptDetails`;
   `getResearchJob` must show the `page` and `collection` parameters.
7. Add these conversation starters:
   - Find manuscripts containing this Hebrew phrase and show the matching text.
   - Show me ENA 1628.38 and explain what evidence is available.
   - Find parallels to this passage, allowing spelling differences.
   - חפש מקבילות לקטע הזה והצג סימני מדף וקישורים למקורות.
8. Run the tests in `acceptance-tests.md` in the Action tester and GPT preview.
9. Set the Action privacy policy URL to
   `https://genizahsearch.com/api/chatgpt/privacy`.
   Open it signed out to verify it loads. The policy is maintained in `privacy.html`;
   keep it aligned with actual hosting, logging and analytics practices.
10. Test a shared link from a separate researcher account before public distribution.

The instructions require source-specific credits inside generated files, including
the full MiDRASH citation from `shared/export_utils.py` when its automatic text is
used, and actual scholar/provider credits for PGP/FGP material. They also include
Web Search and Data Analysis guidance; enable these capabilities for external
scholarship and downloadable files.

No custom visual interface, Python execution, image generation, or knowledge-file
upload is required for the actions. An image link alone does not enable or
prove image inspection. ChatGPT may ask the user to allow API calls.

## Updating an existing GPT

Deploying the server does not replace the schema saved in an existing GPT. After a
schema change: deploy, re-import `https://genizahsearch.com/api/chatgpt/openapi.json`
in the GPT's Action editor, replace the Instructions with `instructions.md` (replace
the old text, never append to it), save, and check the actions as in step 6 above.
A restart loses running jobs, so start new searches after a deploy. A change to the
instructions' credits or to the privacy page needs no schema re-import.

## Manuscript details

`getManuscriptDetails` (`GET /api/chatgpt/manuscript-details`) takes one section: `fjms_catalog`,
`fjms_bibliography`, `fjms_catalog_refs`, `nli_catalog`, `nli_bibliography`,
`pgp_sources`, or `fgp_sources`. Use a returned sys_id. Responses identify the
provider and local availability; record fields preserve citations and source roles.
FJMS catalog detail retains category and catalog-record identifiers. NLI bibliography
preserves raw MARC citations. Source lists omit edition text; browse also carries
the selected PGP document's transcription_source and doc_relation.

Pages contain at most ten records and 70 KB of encoded record data. Continue with
next_offset and the same snapshot. Snapshots last at most ten minutes and can be
evicted earlier; 409 requires starting the section again, not combining snapshots.
The cache holds at most 32 sections / 8 MiB; each section is limited to 1 MiB.
Oversized records or sections fail explicitly. Two local lookups can run at once;
requests for the same section share work, including after a ten-second HTTP wait
expires. Existing API mode and client-IP rate guards apply. No remote source fetch,
corpus search, or transcription download is initiated by this action.

NLI reads only the website's existing MARC cache. Missing cache/source data and local
coverage are disclosed; an empty list is not proof of no bibliography. Existing
source-service methods can return empty lists after internal lookup failures, so
the coverage warning explicitly preserves that uncertainty.

## Verify and maintain

```bash
python integrations/chatgpt/build_schema.py
pytest tests/test_chatgpt_api.py tests/test_chatgpt_jobs.py tests/test_chatgpt_pagination.py tests/test_chatgpt_details.py -q
python integrations/chatgpt/validate.py --captures scratch/chatgpt-smoke
# After deployment; these calls use public example manuscript text:
python integrations/chatgpt/smoke_test.py --api-prefix /api/chatgpt
```

Schema validation needs `jsonschema` and `openapi-spec-validator`; adapter tests
need the project's FastAPI, httpx, and pytest dependencies. The smoke test itself
uses only Python's standard library. It records latency, status, errors, warnings,
and size. Direct HTTP success is necessary but does not prove ChatGPT connectivity.
Broad fuzzy searches may still time out; test and report that behavior honestly.

The facade reuses this repository's API and research guidance; no code from
a third-party unofficial MCP implementation was copied. The hosted MCP server
(`integrations/mcp/`) is separate from this GPT.

Official requirements checked 2026-09-14:
[GPT Actions setup](https://developers.openai.com/api/docs/actions/getting-started),
[timeouts, payload limits and read-only confirmation flags](https://developers.openai.com/api/docs/actions/production).
