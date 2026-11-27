## [Unreleased] -- A plain page for each manuscript's record (web, branch `claude/pr3a-record-page-46d4bf`)

A manuscript's catalogue record can now be read without JavaScript, at
`/manuscript/<system number>` and `/manuscript?shelfmark=<shelfmark>`: ordinary HTML in which
every fact is visible text (new `web/record_page.py`; the record itself from the new
`shared/manuscript_record.py`). One agent made about 3,000 requests looking for one fragment
and its description, and for a date its catalogue does not have.

- **The record:** shelfmark, other call numbers, title and library; the domains; each
  catalogue record with its source (material, vocalization, script, language, condition,
  leaves, columns, lines, passages); the descriptions and full catalogue texts; the
  bibliography; the PGP document; the edition credits; the transcribed pages, each with its
  locator; and the images the library cross-reference records. The two lists are not paired:
  an image address is given only for a page whose own locator holds the library's image id.
- **Credits:** the page shows no transcription text, but what it lists is credited as every
  other surface credits it (`shared/transcription_credits.py`): the transcribed pages with the
  MiDRASH citation, and each PGP or FGP edition or translation with its provider, its scholar
  or FGP credit, and PGP's address.
- **What the catalogue does not say is said:** "The catalogue records give no date of
  copying." (and of place), only after a read of the catalogue that succeeded. A part that
  could not be read says so.
- **A shelfmark lookup says how it matched** (`web/services.py::resolve_shelfmark`): one
  manuscript redirects to its record, several are listed, and a similar shelfmark is listed
  under "No manuscript has exactly this shelfmark", never opened. Browse is unchanged.
- **Never a false answer while the catalogue loads:** 503 with Retry-After until
  `libraries.csv` has been read to the end (`MetadataManager.catalogue_loaded`).
- **Bounded:** every blocking read runs on a small pool under one one-second deadline; a
  place is given back only when its read really ends.
- **Limits:** the page spends the manuscript-details counters (30 a minute, 2,000 a day per
  address), now owned by `web/manuscript_limits.py` and shared with the details route.
- **Who may fetch it:** robots.txt disallows `/manuscript` to crawlers in general and to the
  Internet Archive, and allows it to ChatGPT-User, Claude-User and Perplexity-User, whose group
  repeats every other rule. The groups no longer open with `Allow: /` or hold an empty line,
  which hid the disallows from some parsers. Archive crawlers are refused the page at run time.
  It is never indexed, never cached (`no-store`) and sets no session cookie.
- **Readers that say when they failed:** the FJMS domains, catalogue records, catalogue
  detail, bibliography and catalogue references, the PGP document and its addresses, and the
  NLI image list take
  `strict=True`, which raises instead of answering empty; `load_section` passes it on. Their
  default is unchanged.
- **Counting:** `capture_api_event` has three new properties: the outcome, how the shelfmark
  matched, and whether every part was read.
